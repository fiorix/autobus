//! How nodes come in: join tokens, the identities they grant, and the new
//! member ID of a node that has lost its registry.

use autobus_core::id::{
    ClientKey, ClusterId, Incarnation, NodeId, NodeKey, ReplicaId, Roles, Slot, TokenId,
};
use autobus_core::registry::{Applied, Genesis, MAX_TOKEN_LIFE_MS, Outcome, Rebind, Rejected};
use sha2::{Digest, Sha256};

use crate::apply::{Changes, describes_node};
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

/// Who a node is, once a seed has admitted it or got it another member ID.
///
/// The first two and the last one come from the node itself. If the seed could
/// supply them, they would prove nothing about what it sends next.
#[derive(Clone, Debug)]
pub struct Admitted {
    /// The cluster that the token of the node names.
    pub cluster: ClusterId,
    /// The public key of the node.
    pub key: NodeKey,
    /// Its identity, as the seed answered.
    pub node: NodeId,
    /// Its consensus member id, as the seed answered.
    pub replica: ReplicaId,
    /// The consensus configuration that the seed answered with.
    pub genesis: Genesis,
    /// The slot that the seed answered with. It had applied that slot, and
    /// the node was admitted by then, or had that member ID.
    pub through: Slot,
    /// The last boot that the store of the node began, `None` if it never did.
    pub last_boot: Option<Incarnation>,
}

/// What an admin asks of a new token.
#[derive(Clone, Copy)]
pub(crate) struct TokenRequest {
    pub by: ClientKey,
    pub secret_sha256: [u8; 32],
    pub expires_ms: u64,
    pub uses: u32,
    pub roles: Roles,
}

/// The token that a seed checked for a joining node.
#[derive(Clone, Copy)]
pub(crate) struct Checked {
    pub token: TokenId,
    pub secret_sha256: [u8; 32],
    pub expires_ms: u64,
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
            return if token.uses == 0 {
                Err(Rejected::TokenRefused)
            } else if token.answers(&request) {
                Ok(Applied::TokenCreate)
            } else {
                Err(Rejected::Invalid)
            };
        }
        // One that admits for no role would admit nobody.
        if request.uses == 0 || request.roles == Roles::NONE {
            return Err(Rejected::Invalid);
        }
        // An expired token leaves nothing behind that would tell a late copy
        // of its creation from a new one.
        if request.expires_ms <= self.clock.time_ms {
            return Err(Rejected::TokenRefused);
        }
        if request.expires_ms > self.last_expiry_ms() {
            return Err(Rejected::Invalid);
        }
        let token = Token {
            by: request.by,
            secret_sha256: request.secret_sha256,
            uses: request.uses,
            roles: request.roles,
            expires_ms: request.expires_ms,
            uses_left: request.uses,
        };
        self.tokens.insert(id, token);
        changes.tokens = true;
        Ok(Applied::TokenCreate)
    }

    /// The latest registry time at which a token that is made now can expire.
    pub(crate) fn last_expiry_ms(&self) -> u64 {
        self.clock.time_ms.saturating_add(MAX_TOKEN_LIFE_MS)
    }

    /// Leaves a token no uses. It stays until it expires, so that a late
    /// copy of its creation makes no new one.
    ///
    /// The creation can also be on its way still. Whoever asked for it went
    /// by a registry time that has passed, so it has expired by the time that
    /// one asked for now would, and until then the revocation is on record.
    pub(crate) fn revoke_token(
        &mut self,
        by: &ClientKey,
        id: TokenId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(by)?;
        let revoked = Token::never_made(*by, self.last_expiry_ms());
        let token = self.tokens.entry(id).or_insert_with(|| {
            changes.tokens = true;
            revoked
        });
        changes.tokens |= token.uses_left > 0;
        token.uses_left = 0;
        Ok(Applied::RevokeToken)
    }

    pub(crate) fn admit(
        &mut self,
        slot: Slot,
        checked: Checked,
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
        let Candidate {
            url,
            zone,
            roles,
            weight,
            ..
        } = candidate;
        if !describes_node(url, zone, roles, weight) {
            return Err(Rejected::Invalid);
        }
        let token = self.tokens.get_mut(&checked.token);
        let token = token.ok_or(Rejected::TokenRefused)?;
        // The seed can have checked an earlier token of the same name. One
        // that is made again with the same secret expires later.
        let is_checked =
            token.secret_sha256 == checked.secret_sha256 && token.expires_ms == checked.expires_ms;
        if !is_checked || token.uses_left == 0 || !token.roles.contains(candidate.roles) {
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
        let admitted = Node::new(
            replica,
            candidate.key,
            candidate.url.to_owned(),
            candidate.zone.cloned(),
            candidate.roles,
            candidate.weight,
            slot,
        );
        self.nodes.insert(node, admitted);
        changes.tokens = true;
        changes.nodes.insert(node);
        Ok(Applied::Admit { node, replica })
    }

    /// Gives the node `id` another member ID in place of `request.previous`,
    /// because its registry is lost. Nothing else about it changes, as it
    /// still has its store.
    ///
    /// The registry held what the node promised in consensus. A voter could
    /// contradict that from then on, and so could a copy of the node that
    /// still runs, once it votes.
    pub(crate) fn rebind(
        &mut self,
        id: NodeId,
        request: Rebind,
        last_boot: Option<Incarnation>,
        changes: &mut Changes,
    ) -> Outcome {
        let node = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?;
        if !node.is_member() {
            return Err(Rejected::NodeIs { state: node.state });
        }
        let replica = node.replica;
        let last = node.rebind;
        // The node may have lost the first answer, and can run or vote since.
        if let Some(last) = last.filter(|last| last.operation == request.operation) {
            return if last == request {
                Ok(Applied::Rebind { replica })
            } else {
                Err(Rejected::NonceConflict)
            };
        }
        if replica != request.previous {
            let operation = last.map(|last| last.operation);
            return Err(Rejected::Rebound { replica, operation });
        }
        if self.is_elected(replica) {
            return Err(Rejected::StillVotes);
        }
        if last_boot != self.incarnation(id) {
            let current = node.boot_slot();
            return Err(Rejected::StaleBoot { current });
        }
        if node.up {
            return Err(Rejected::StillRuns);
        }
        let next = self.next_replica;
        let after = next.0.checked_add(1).ok_or(Rejected::Exhausted)?;
        let node = self.nodes.get_mut(&id).ok_or(Rejected::UnknownNode)?;
        self.next_replica = ReplicaId(after);
        node.replica = next;
        node.rebind = Some(request);
        changes.nodes.insert(id);
        Ok(Applied::Rebind { replica: next })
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
    /// What stands for a token that was revoked before it was made. Every
    /// other one began with a use.
    fn never_made(by: ClientKey, expires_ms: u64) -> Self {
        Self {
            by,
            secret_sha256: [0; 32],
            uses: 0,
            roles: Roles::NONE,
            expires_ms,
            uses_left: 0,
        }
    }

    /// Whether the registry can hold it at `now_ms`, if none that is made now
    /// can last beyond `last_ms`. When the clock ends, those are the same.
    pub(crate) fn is_possible(&self, now_ms: u64, last_ms: u64) -> bool {
        (now_ms < self.expires_ms || now_ms == last_ms)
            && self.expires_ms <= last_ms
            && self.uses_left <= self.uses
            && (self.uses == 0 || self.roles != Roles::NONE)
    }

    /// Whether it is what `request` asked for, by the terms it began with.
    fn answers(&self, request: &TokenRequest) -> bool {
        self.by == request.by
            && self.secret_sha256 == request.secret_sha256
            && self.expires_ms == request.expires_ms
            && self.uses == request.uses
            && self.roles == request.roles
    }
}
