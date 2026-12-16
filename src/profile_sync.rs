use std::collections::BTreeMap;
use std::time::Duration;

use gouda_core::RequestContext;
use gouda_proto::chat::{PresenceState, UserStatus};
use gouda_proto::chat::builder::UserChangeEventBuilder;
use gouda_proto::chat::response_container::Content as ResponseContent;
use ruma_common::OwnedUserId;
use ruma_common::profile::{CallProfileField, ProfileFieldValue, StatusProfileField};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::SessionContext;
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

#[derive(Clone)]
pub struct ProfileSyncManager {
    ctx: RequestContext,
    client: matrix_sdk::Client,
}

impl ProfileSyncManager {
    pub fn new(ctx: RequestContext, client: matrix_sdk::Client) -> Self {
        Self { ctx, client }
    }

    pub fn from_session(ctx: RequestContext, session: &SessionContext) -> Self {
        Self::new(ctx, session.client.clone())
    }

    pub async fn start_profile_sync_loop(self) -> Result<()> {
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
        let url = self
            .client
            .homeserver()
            .join(SYNC_ENDPOINT)
            .map_err(|_| Error::internal("Unable to join sync url"))?;

        let mut since: Option<String> = None;

        tokio::spawn(async move {
            loop {
                log::debug!("Starting profile sync");

                let mut req = http
                    .get(url.clone())
                    .bearer_auth(self.client.access_token().unwrap_or_default())
                    .query(&[
                        ("filter", filter.as_str()),
                        ("timeout", &SYNC_TIMEOUT_MS.as_millis().to_string()),
                    ]);

                if let Some(s) = &since {
                    req = req.query(&[("since", s)]);
                }

                let Ok(resp) = self.send_request(req).await else {
                    tokio::time::sleep(SYNC_INTERVAL_MS).await;
                    break;
                };

                log::trace!("Received profile sync response: {resp:?}");

                since = Some(resp.next_batch.clone());

                self.process_sync_response(resp).await;

                tokio::time::sleep(SYNC_INTERVAL_MS).await;
            }
        });

        Ok(())
    }

    async fn send_request(&self, req: reqwest::RequestBuilder) -> Result<ProfileSync> {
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

    async fn process_sync_response(&self, resp: ProfileSync) {
        log::debug!("Processing profile sync response");

        for (user_id, entry) in resp.users {
            let Some(fields) = entry.profile_updates else {
                log::trace!("User {user_id} is no longer being tracked");
                continue;
            };

            if fields.is_empty() {
                continue;
            }

            log::trace!("User {user_id} profile updates: {fields:?}");

            self.build_and_send_event(user_id, fields).await;
        }
    }

    async fn build_and_send_event(&self, user_id: OwnedUserId, fields: BTreeMap<String, Value>) {
        let mut builder = UserChangeEventBuilder::new(user_id);

        for (field, value) in fields {
            log::trace!("Processing user profile field: {field}, {value}");

            match field.as_str() {
                MATRIX_ID_STATUS => {
                    let status_message: Option<String> = match value {
                        Value::Null => Some(String::new()),
                        value => {
                            let Ok(value) = self.parse_status_value(value) else {
                                continue;
                            };

                            Some(format!("{} {}", value.emoji, value.text))
                        }
                    };

                    let status = UserStatus {
                        state: PresenceState::Online.into(),
                        status_message,
                    };

                    builder = builder.change_status(status);
                },
                MATRIX_ID_CALL => {
                    let state: PresenceState = match value {
                        Value::Null => PresenceState::Online,
                        value => {
                            let Ok(_) = self.parse_call_value(value) else {
                                continue;
                            };

                            PresenceState::OnCall
                        }
                    };

                    let status = UserStatus {
                        state: state.into(),
                        status_message: None,
                    };

                    builder = builder.change_status(status);
                },
                _ => (),
            }
        }

        self.ctx.send_event(ResponseContent::UserChangeEvent(builder.to_proto())).await;
    }

    fn parse_status_value(&self, value: Value) -> Result<StatusProfileField> {
        let Value::Object(obj) = value else {
            log::error!("Unexpected value for profile field {MATRIX_ID_STATUS:?}");
            return Err(Error::internal("Unexpected profile field value"));
        };

        todo!("Parse status value")
    }

    fn parse_call_value(&self, value: Value) -> Result<CallProfileField> {
        let Value::Object(obj) = value else {
            log::error!("Unexpected value for profile field {MATRIX_ID_CALL:?}");
            return Err(Error::internal("Unexpected profile field value"));
        };

        todo!("Parse call value")
    }
}
