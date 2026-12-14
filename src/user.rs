use gouda_core::RequestContext;
use gouda_proto::chat::response_container::Content as ResponseContent;
use gouda_proto::chat::*;
use matrix_sdk::Client;
use ruma_common::{OwnedMxcUri, OwnedUserId, UserId};

use crate::bridge::IntoChat;
use crate::client::SessionContext;
use crate::error::{self, Error, Result};
use crate::media::MediaManager;
use crate::proto_cache::ProtoCache;

#[derive(Clone)]
pub struct UserManager {
    context: RequestContext,
    client: Client,
    proto_cache: ProtoCache,
    media_manager: MediaManager,
}

impl UserManager {
    pub fn from_session(context: RequestContext, session: &SessionContext) -> Self {
        Self {
            context,
            client: session.client.clone(),
            proto_cache: session.proto_cache.clone(),
            media_manager: session.media_manager.clone(),
        }
    }

    /// Gets and syncs a user.
    /// If the user is already stored in the cache, they will be retrieved from the cache and
    /// synced in the background. If the user has not yet been cached, this method
    /// retrieves the user from the server and blocks once all data has been retrieved.
    pub async fn get_and_sync_user(&self, user_id: OwnedUserId) -> Result<User> {
        match self.proto_cache.cached_user(&user_id) {
            Some(user) => {
                log::debug!("User has already been cached before");
                self.clone().sync_cached_user(user_id);
                Ok(user)
            }
            None => {
                log::debug!("User has not been cached before");
                let user = self.fetch_user(&user_id).await?;
                Ok(user)
            }
        }
    }

    /// Fetches a user from the matrix server. Blocks until all
    /// data is received.
    async fn fetch_user(&self, user_id: &UserId) -> Result<User> {
        use matrix_sdk::ruma::api::client::profile::DisplayName;

        log::debug!("Fetching user {user_id} from matrix server");

        let profile = self
            .client
            .account()
            .fetch_user_profile_of(user_id)
            .await
            .map_err(|_| Error::UserNotFound)?;

        let display_name = profile.get_static::<DisplayName>().unwrap_or_default();

        let proto = User {
            user_id: user_id.to_string(),
            display_name,
            avatar_path: self
                .media_manager
                .get_user_avatar_path(user_id.to_owned())
                .await,
            status: fetch_status(&self.client, user_id).await.ok(),
        };

        Ok(proto)
    }

    /// Sync the given user in the background.
    fn sync_cached_user(self, user_id: OwnedUserId) {
        tokio::spawn(async move {
            log::info!("Syncing cached user {user_id} in the background");

            let fetched = match self.fetch_user(&user_id).await {
                Ok(fetched) => fetched,
                Err(err) => {
                    log::error!("Error syncing cached user: {err}");
                    return;
                }
            };

            let cached = self.proto_cache.cached_user(user_id).unwrap_or_default();

            if cached != fetched {
                log::debug!(
                    "Cached user is no longer up to date. Old: {cached:?} new: {fetched:?}"
                );

                let proto =
                    builder::UserChangeEventBuilder::compare_users(&cached, &fetched).to_proto();

                self.context
                    .send_event(ResponseContent::UserChangeEvent(proto))
                    .await;

                // We don't have to manually overwrite the cache here, as the user change event
                // send to the application will trigger the necessary cache changes.
            } else {
                log::debug!("Cached user is still up to date");
            }
        });
    }
}

/// Retrieves the avatar URL from the user profile using the specified user ID.
/// Returns Ok(None) if the user does not have an avatar set.
pub async fn fetch_avatar_uri(
    client: &Client,
    user_id: OwnedUserId,
) -> Result<Option<OwnedMxcUri>> {
    use ruma_common::profile::{ProfileFieldName, ProfileFieldValue};

    log::debug!("Fetching avatar uri for user: '{user_id}'");

    let result = client
        .account()
        .fetch_profile_field_of(user_id, ProfileFieldName::AvatarUrl)
        .await;

    let field = match result {
        Ok(field) => field,
        Err(err) => if is_profile_field_not_found_err(&err) {
            log::debug!("Profile field was not found");
            return Ok(None);
        } else {
            log::error!("Error retrieving avatar uri profile field: {err}");
            return Err(err.into());
        }
    };

    match field {
        Some(uri) => {
            if let ProfileFieldValue::AvatarUrl(url) = uri {
                log::debug!("Successfully received avatar URL from user profile");
                Ok(Some(url))
            } else {
                log::error!("Received unexpected profile field value");
                Err(Error::internal("received unexpected profile field value"))
            }
        }
        None => Ok(None),
    }
}

fn is_profile_field_not_found_err(err: &matrix_sdk::Error) -> bool {
    if error::is_matrix_404_err(err) {
        true
    } else if err.to_string().contains("invalid type: null") {
        true
    } else {
        false
    }
}

pub async fn fetch_status(client: &Client, user_id: &UserId) -> Result<UserStatus> {
    log::debug!("Fetching UserStatus for user '{user_id}'");

    Ok(UserStatus {
        state: fetch_user_presence(client, user_id)
            .await
            .unwrap_or(PresenceState::Unknown)
            .into(),
        status_message: fetch_user_status_message(client, user_id)
            .await
            .unwrap_or_default(),
    })
}

async fn fetch_user_presence(client: &Client, user_id: &UserId) -> Result<PresenceState> {
    use matrix_sdk::ruma::api::client::presence::get_presence;

    if fetch_user_on_call(client, user_id)
        .await
        .unwrap_or_default()
    {
        return Ok(PresenceState::OnCall);
    }

    log::debug!("Requesting presence state for user '{user_id}'");

    let request = get_presence::v3::Request::new(user_id.to_owned());

    let response = client.send(request).await.inspect_err(|err| {
        log::error!("Error retrieving presence state for user {user_id}: {err}")
    })?;

    Ok(response.presence.into_chat())
}

pub async fn set_user_status_message(client: &Client, status_message: String) -> Result<()> {
    log::debug!("Setting status message for our own user: {status_message}");

    use ruma_common::profile::{ProfileFieldValue, StatusProfileField};

    let mut iter = status_message.chars().into_iter();

    let emoji = iter.next().unwrap_or_default().to_string();
    let message: String = iter.collect();

    log::trace!("Emoji: {emoji}, message: {message}");

    let value = StatusProfileField::new(message, emoji);

    client
        .account()
        .set_profile_field(ProfileFieldValue::Status(value))
        .await
        .inspect_err(|err| log::error!("Error setting profile status field: {err}"))
        .map_err(|err| err.into())
}

pub async fn remove_user_status_message(client: &Client) -> Result<()> {
    log::debug!("Removing status message for our own user");

    client
        .account()
        .delete_profile_field(ruma_common::profile::ProfileFieldName::Status)
        .await
        .map_err(|err| err.into())
}

pub async fn fetch_user_status_message(
    client: &Client,
    user_id: &UserId,
) -> Result<Option<String>> {
    use ruma_common::profile::{ProfileFieldName, ProfileFieldValue};

    log::debug!("Fetching user status message for user: '{user_id}'");

    let result = client
        .account()
        .fetch_profile_field_of(user_id.to_owned(), ProfileFieldName::Status)
        .await;

    let field = match result {
        Ok(field) => field,
        Err(err) => if is_profile_field_not_found_err(&err) {
            log::debug!("Profile field was not found");
            return Ok(None);
        } else {
            log::error!("Error receiving status message for {user_id}: {err}");
            return Err(err.into());
        }
    };

    let Some(field) = field else {
        log::debug!("User does not have a profile field set");
        return Ok(None);
    };

    if let ProfileFieldValue::Status(status) = field {
        log::debug!("Received status profile field: {status:?}");
        return Ok(Some(format!("{} {}", status.emoji, status.text)));
    }

    log::warn!("Profile field is not of type Status");

    Ok(None)
}

pub async fn remove_on_call(client: &Client) -> Result<()> {
    log::debug!("Removing OnCall field for our own user");

    client
        .account()
        .delete_profile_field(ruma_common::profile::ProfileFieldName::Call)
        .await
        .inspect_err(|err| log::error!("Error deleting OnCall field for our own user: {err}"))
        .map_err(|err| err.into())
}

pub async fn set_on_call(client: &Client) -> Result<()> {
    use ruma_common::profile::{CallProfileField, ProfileFieldValue};

    log::debug!("Setting OnCall field for our own user");

    let value = CallProfileField::new();

    client
        .account()
        .set_profile_field(ProfileFieldValue::Call(value))
        .await
        .inspect_err(|err| log::error!("Error setting OnCall field for our own user: {err}"))
        .map_err(|err| err.into())
}

pub async fn fetch_user_on_call(client: &Client, user_id: &UserId) -> Result<bool> {
    use ruma_common::profile::{ProfileFieldName, ProfileFieldValue};

    log::debug!("Fetching OnCall profile field for user: '{user_id}'");

    let result = client
        .account()
        .fetch_profile_field_of(user_id.to_owned(), ProfileFieldName::Call)
        .await;

    let field = match result {
        Ok(field) => field,
        Err(err) => if is_profile_field_not_found_err(&err) {
            log::debug!("Profile field was not found");
            return Ok(false);
        } else {
            log::error!("Error fetching OnCall field for user {user_id}: {err}");
            return Err(err.into());
        }
    };

    let Some(field) = field else {
        log::debug!("OnCall profile field for user is not set");
        return Ok(false);
    };

    Ok(matches!(field, ProfileFieldValue::Call(_)))
}

use std::collections::BTreeMap;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
struct ProfileSync {
    next_batch: String,
    #[serde(rename = "org.matrix.msc4429.users", default)]
    users: BTreeMap<OwnedUserId, UserEntry>,
}

#[derive(Deserialize)]
struct UserEntry {
    profile_updates: Option<BTreeMap<String, Value>>,
}

pub async fn profile_sync_loop(client: matrix_sdk::Client) -> Result<()> {
    let filter = json!({
        "presence": { "types": [] },
        "account_data": { "types": [] },
        "room": { "rooms": [], "account_data": { "types": [] } },
        "org.matrix.msc4429.profile_fields": { "ids": ["org.matrix.msc4426.status", "org.matrix.msc4426.call", "displayname", "avatar_url"] }
    })
    .to_string();

    let http = reqwest::Client::new();
    let url = client.homeserver().join("_matrix/client/v3/sync").map_err(|_| Error::internal("Unable to join sync url"))?;
    let mut since: Option<String> = None;

    tokio::spawn(async move {
        loop {
            let mut req = http
                .get(url.clone())
                .bearer_auth(client.access_token().unwrap_or_default())
                .query(&[("filter", filter.as_str()), ("timeout", "30000")]);
            if let Some(s) = &since {
                req = req.query(&[("since", s)]);
            }
            let resp: ProfileSync = req.send().await.expect("ERROR_PROFILE_SYNC").error_for_status().expect("ERROR_FOR_STATUS").json().await.expect("ERROR");

            for (user_id, entry) in resp.users {
                match entry.profile_updates {
                    None => { log::debug!("DROPPING_USER: {user_id:?}") }
                    Some(fields) => {
                        for (field, value) in fields {
                            log::debug!("FIELD: {field:?}, VALUE: {value:?}");
                            // if value.is_null() { /* remove field */ } else { /* set field */ }
                        }
                    }
                }
            }

            since = Some(resp.next_batch);
        }
    });

    Ok(())
}
