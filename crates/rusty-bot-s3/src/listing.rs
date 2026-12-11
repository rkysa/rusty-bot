use super::{
    metadata, read_error, IoBudget, ObjectError, ObjectList, ObjectPage, ObjectResult, S3Objects,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rusty_bot_objects::adapter::{valid_cursor, validate_list};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

const MAX_SERVICE_TOKEN_BYTES: usize = 2_900;

impl S3Objects {
    pub(crate) async fn page(
        &self,
        request: ObjectList,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectPage> {
        validate_list(&request)?;
        let prefix = self.key(&request.prefix, true)?;
        let cursor = Cursor::new(self.scope, &request);
        let token = request
            .cursor
            .as_deref()
            .map(|value| cursor.decode(value))
            .transpose()?;
        let response = budget
            .read(async {
                self.client
                    .list_objects_v2()
                    .bucket(&self.bucket)
                    .set_prefix((!prefix.is_empty()).then(|| prefix.clone()))
                    .max_keys(request.limit as i32)
                    .set_continuation_token(token.clone())
                    .send()
                    .await
                    .map_err(read_error)
            })
            .await?;
        let next_token = response.next_continuation_token();
        if response.contents().len() > request.limit
            || response.is_truncated() != Some(next_token.is_some())
            || (next_token.is_some() && next_token == token.as_deref())
            || !response.common_prefixes().is_empty()
        {
            return Err(ObjectError::Unavailable);
        }
        let mut entries = Vec::with_capacity(response.contents().len());
        let mut seen = HashSet::with_capacity(response.contents().len());
        for entry in response.contents() {
            let raw = entry
                .key()
                .filter(|key| key.starts_with(&prefix))
                .ok_or(ObjectError::Unavailable)?;
            let key = raw
                .strip_prefix(&self.prefix)
                .ok_or(ObjectError::Unavailable)?;
            // A bucket's scope marker is the logical root, not a readable key.
            if key.is_empty() {
                continue;
            }
            if !seen.insert(key) {
                return Err(ObjectError::Unavailable);
            }
            entries.push(metadata(key, entry.size(), None, entry.e_tag())?);
        }
        Ok(ObjectPage {
            entries,
            next_cursor: next_token.map(|token| cursor.encode(token)).transpose()?,
        })
    }
}

struct Cursor([u8; 32]);
impl Cursor {
    fn new(storage: [u8; 32], request: &ObjectList) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rusty-bot/s3/list/v1");
        hash.update(storage);
        hash.update((request.limit as u64).to_be_bytes());
        hash.update(request.prefix.as_bytes());
        Self(hash.finalize().into())
    }

    fn encode(&self, token: &str) -> ObjectResult<String> {
        if !valid_token(token) {
            return Err(ObjectError::Unavailable);
        }
        let mut payload = self.0.to_vec();
        payload.extend_from_slice(token.as_bytes());
        let output = URL_SAFE_NO_PAD.encode(payload);
        debug_assert!(valid_cursor(&Some(output.clone())));
        Ok(output)
    }

    fn decode(&self, cursor: &str) -> ObjectResult<String> {
        let error = || ObjectError::Invalid("S3 listing cursor");
        let payload = URL_SAFE_NO_PAD.decode(cursor).map_err(|_| error())?;
        let (scope, token) = payload.split_at_checked(self.0.len()).ok_or_else(error)?;
        let token = std::str::from_utf8(token).map_err(|_| error())?;
        if scope != self.0 || !valid_token(token) {
            return Err(error());
        }
        Ok(token.into())
    }
}

fn valid_token(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= MAX_SERVICE_TOKEN_BYTES
        && !token.chars().any(char::is_control)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_cursors_are_bounded_and_scope_prefix_and_page_size_bound() {
        let mut req = ObjectList {
            prefix: "notes/".into(),
            limit: 2,
            cursor: None,
        };
        let cursor = Cursor::new([0; 32], &req);
        let token = "some+/opaque==";
        let encoded = cursor.encode(token).unwrap();
        assert_eq!(cursor.decode(&encoded).unwrap(), token);
        assert!(Cursor::new([1; 32], &req).decode(&encoded).is_err());
        req.limit = 3;
        assert!(Cursor::new([0; 32], &req).decode(&encoded).is_err());
        req.limit = 2;
        req.prefix = "elsewhere/".into();
        assert!(Cursor::new([0; 32], &req).decode(&encoded).is_err());
        assert!(cursor
            .encode(&"a".repeat(MAX_SERVICE_TOKEN_BYTES + 1))
            .is_err());
        assert!(cursor.encode("\na").is_err());
    }
}
