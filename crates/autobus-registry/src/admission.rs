//! How further nodes come in: join tokens and the identities they grant.

use std::collections::BTreeSet;

use autobus_core::id::{ClientKey, ClusterId, NodeId, NodeKey, ReplicaId, Roles, TokenId};
use autobus_core::registry::{Applied, NodeState, Outcome, Rejected};
use sha2::{Digest, Sha256};

use crate::apply::{Changes, describes_node};
use crate::record::Record;
use crate::state::{Node, State, Token};

/// The hash under which the registry knows the secret of a join token, as
/// [`Command::TokenCreate`](autobus_core::registry::Command::TokenCreate)
/// carries it.
///
/// It covers the cluster and the token, so a secret opens nothing else.
pub fn token_hash(cluster: ClusterId, token: TokenId, secret: &[u8; 32]) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"autobus-token-v1\0")
        .chain_update(cluster.0)
        .chain_update(token.0)
        .chain_update(secret)
        .finalize()
        .into()
}

/// What an admin asks of a new token.
#[derive(Clone, Copy)]
pub(crate) struct TokenRequest {
    pub by: ClientKey,
    pub secret_sha256: [u8; 32],
    pub ttl_ms: u64,
    pub uses: u32,
    pub roles: Roles,
}

/// What a joining node says about itself.
#[derive(Clone, Copy)]
pub(crate) struct Candidate<'a> {
    pub key: NodeKey,
    pub url: &'a str,
    pub zone: Option<&'a String>,
    pub roles: Roles,
    pub weight: u32,
}

impl State {
    pub(crate) fn token_create(
        &mut self,
        id: TokenId,
        request: TokenRequest,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(&request.by)?;
        if let Some(token) = self.tokens.get(&id) {
            return if token.answers(&request) {
                Ok(Applied::TokenCreate)
            } else {
                Err(Rejected::Invalid)
            };
        }
        if request.ttl_ms == 0 || request.uses == 0 {
            return Err(Rejected::Invalid);
        }
        let expires_ms = self.clock.time_ms.checked_add(request.ttl_ms);
        let token = Token {
            by: request.by,
            secret_sha256: request.secret_sha256,
            ttl_ms: request.ttl_ms,
            uses: request.uses,
            roles: request.roles,
            expires_ms: expires_ms.ok_or(Rejected::Invalid)?,
            uses_left: request.uses,
        };
        self.tokens.insert(id, token);
        changes.tokens = true;
        Ok(Applied::TokenCreate)
    }

    pub(crate) fn admit(
        &mut self,
        token: TokenId,
        candidate: Candidate<'_>,
        changes: &mut Changes,
    ) -> Outcome {
        // The node may have lost the first answer, and by now the token can
        // be used up or gone.
        let known = self.nodes.iter().find(|(_, n)| n.key == candidate.key);
        if let Some((id, node)) = known {
            return if node.is_member() {
                Ok(Applied::Admit {
                    node: *id,
                    replica: node.replica,
                })
            } else {
                Err(Rejected::NotPermitted)
            };
        }
        if !describes_node(candidate.url, candidate.zone, candidate.weight) {
            return Err(Rejected::Invalid);
        }
        let token = self.tokens.get_mut(&token).ok_or(Rejected::TokenRefused)?;
        if token.uses_left == 0 || !token.roles.contains(candidate.roles) {
            return Err(Rejected::TokenRefused);
        }
        let (node, replica) = (self.next_node, self.next_replica);
        let (Some(after_node), Some(after_replica)) =
            (node.0.checked_add(1), replica.0.checked_add(1))
        else {
            return Err(Rejected::Exhausted);
        };
        token.uses_left -= 1;
        self.next_node = NodeId(after_node);
        self.next_replica = ReplicaId(after_replica);
        let admitted = Node {
            replica,
            key: candidate.key,
            url: candidate.url.to_owned(),
            zone: candidate.zone.cloned(),
            roles: candidate.roles,
            weight: candidate.weight,
            state: NodeState::Active,
            up: false,
            boot: None,
            used_nonces: BTreeSet::new(),
            record: Record::default(),
        };
        self.nodes.insert(node, admitted);
        changes.tokens = true;
        changes.nodes.insert(node);
        Ok(Applied::Admit { node, replica })
    }

    /// Drops the tokens that no longer admit anybody because of their age.
    /// Registry time moves in ticks only, so the ones left are good.
    pub(crate) fn expire_tokens(&mut self, changes: &mut Changes) {
        let (now, before) = (self.clock.time_ms, self.tokens.len());
        self.tokens.retain(|_, token| token.expires_ms > now);
        changes.tokens |= self.tokens.len() != before;
    }
}

impl Token {
    /// Whether it is what `request` asked for, by the terms it began with.
    fn answers(&self, request: &TokenRequest) -> bool {
        self.by == request.by
            && self.secret_sha256 == request.secret_sha256
            && self.ttl_ms == request.ttl_ms
            && self.uses == request.uses
            && self.roles == request.roles
    }
}
