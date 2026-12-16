use std::collections::BTreeMap;
use std::time::Duration;

use ruma_common::OwnedUserId;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{Error, Result};

const SYNC_ENDPOINT: &str = "_matrix/client/v3/sync";
const SYNC_TIMEOUT_MS: std::time::Duration = Duration::from_secs(30);
const SYNC_INTERVAL_MS: std::time::Duration = Duration::from_secs(5);

const MATRIX_ID_DISPLAY_NAME: &str = "displayname";
const MATRIX_ID_AVATAR_URL: &str = "avatar_url";

const MATRIX_ID_PROFILE_FIELDS: &str = "org.matrix.msc4429.profile_fields";
const MATRIX_ID_STATUS: &str = "org.matrix.msc4426.status";
const MATRIX_ID_CALL: &str = "org.matrix.msc4426.call";

#[derive(Debug, Deserialize)]
struct ProfileSync {
    next_batch: String,
    #[serde(rename = "org.matrix.msc4429.users", default)]
    users: BTreeMap<OwnedUserId, UserEntry>,
}

#[derive(Debug, Deserialize)]
struct UserEntry {
    profile_updates: Option<BTreeMap<String, Value>>,
}

pub async fn start_profile_sync_loop(client: matrix_sdk::Client) -> Result<()> {
    log::info!("Starting profile sync loop");

    let filter = json!({
        MATRIX_ID_PROFILE_FIELDS: { "ids": [
            MATRIX_ID_STATUS,
            MATRIX_ID_CALL,
            MATRIX_ID_DISPLAY_NAME,
            MATRIX_ID_AVATAR_URL
        ] }
    })
    .to_string();

    let http = reqwest::Client::new();
    let url = client
        .homeserver()
        .join(SYNC_ENDPOINT)
        .map_err(|_| Error::internal("Unable to join sync url"))?;

    let mut since: Option<String> = None;

    tokio::spawn(async move {
        loop {
            log::debug!("Starting profile sync");

            let mut req = http
                .get(url.clone())
                .bearer_auth(client.access_token().unwrap_or_default())
                .query(&[
                    ("filter", filter.as_str()),
                    ("timeout", &SYNC_TIMEOUT_MS.as_millis().to_string()),
                ]);

            if let Some(s) = &since {
                req = req.query(&[("since", s)]);
            }

            let Ok(resp) = send_request(req).await else {
                tokio::time::sleep(SYNC_INTERVAL_MS).await;
                break;
            };

            log::trace!("Received profile sync response: {resp:?}");

            since = Some(resp.next_batch.clone());

            process_sync_response(resp).await;

            tokio::time::sleep(SYNC_INTERVAL_MS).await;
        }
    });

    Ok(())
}

async fn send_request(req: reqwest::RequestBuilder) -> Result<ProfileSync> {
    let result = req
        .send()
        .await
        .inspect_err(|err| log::error!("Error sending profile sync request: {err}"))?;

    let resp: ProfileSync = result
        .json()
        .await
        .inspect_err(|err| log::error!("Error deserializing profile sync response: {err}"))?;

    Ok(resp)
}

async fn process_sync_response(resp: ProfileSync) {
    log::debug!("Processing profile sync response");

    for (user_id, entry) in resp.users {
        match entry.profile_updates {
            None => {
                log::debug!("DROPPING_USER: {user_id:?}")
            }
            Some(fields) => {
                for (field, value) in fields {
                    log::debug!("FIELD: {field:?}, VALUE: {value:?}");
                    // if value.is_null() { /* remove field */ } else { /* set field */ }
                }
            }
        }
    }
}
