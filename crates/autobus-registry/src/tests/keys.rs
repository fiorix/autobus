//! What clients may do, and what becomes of the tokens of those who may no
//! longer make any.

use autobus_core::id::{Permissions, TokenId};
use autobus_core::registry::{
    ExpectedState, KeyAuthor, KeyView, MAX_TOKEN_LIFE_MS, NodeChange, SettingsChange, StopEvidence,
};

use super::leaving::{cancel, demote};
use super::moves::{drain, set_config, undrain};
use super::nodes::{update, weight};
use super::rebalance::rebalance;
use super::shut_out::{block, remove, unblock};
use super::voters::promote;
use super::*;

const SECOND: ClientKey = ClientKey([0xae; 32]);
const THIRD: ClientKey = ClientKey([0xaf; 32]);
const TOKEN: TokenId = TokenId([0x70; 16]);

pub(super) fn set_key(
    by: ClientKey,
    key: ClientKey,
    expect: Slot,
    permissions: Permissions,
    name: Option<String>,
) -> Command {
    Command::SetKey {
        by,
        key,
        expect,
        permissions,
        name,
    }
}

/// The same command, but it is `author` who asks for it.
pub(super) fn signed(author: ClientKey, mut command: Command) -> Command {
    if let Command::TokenCreate { by, .. }
    | Command::RevokeToken { by, .. }
    | Command::SetKey { by, .. }
    | Command::UpdateNode { by, .. }
    | Command::Drain { by, .. }
    | Command::Undrain { by, .. }
    | Command::Block { by, .. }
    | Command::Unblock { by, .. }
    | Command::Remove { by, .. }
    | Command::SetConfig { by, .. }
    | Command::Rebalance { by, .. }
    | Command::Promote { by, .. }
    | Command::Demote { by, .. }
    | Command::CancelVoters { by, .. } = &mut command
    {
        *by = author;
    }
    command
}

pub(super) fn token(by: ClientKey, token: TokenId, expires_ms: u64) -> Command {
    Command::TokenCreate {
        by,
        token,
        secret_sha256: [8; 32],
        expires_ms,
        uses: 3,
        roles: Roles::ALL,
    }
}

pub(super) fn admit(token: TokenId, expires_ms: u64, key: u8) -> Command {
    Command::Admit {
        token,
        secret_sha256: [8; 32],
        expires_ms,
        key: NodeKey([key; 32]),
        url: format!("https://{key}.test"),
        zone: None,
        roles: Roles::ALL,
        weight: 1,
    }
}

impl Rig {
    fn key(&self, key: ClientKey) -> KeyView {
        self.view().keys[&key].clone()
    }

    /// Has the current boot of `node` bring in `key` with the grant `id`.
    pub(super) fn grant(&mut self, node: u64, id: u8, key: ClientKey) -> Outcome {
        let seen = self.applied();
        self.grant_left_at(seen, node, id, key)
    }

    /// The same with a grant that was left when the registry of the node had
    /// applied `seen`.
    fn grant_left_at(&mut self, seen: Slot, node: u64, id: u8, key: ClientKey) -> Outcome {
        let command = Command::NodeGrant {
            from: self.incarnation(node),
            grant: [id; 16],
            key,
            seen,
        };
        self.by(node, command)
    }

    /// Has `by` let `key` do what `permissions` says.
    pub(super) fn set_key(
        &mut self,
        by: ClientKey,
        key: ClientKey,
        permissions: Permissions,
    ) -> Outcome {
        let known = self.view().keys.get(&key).map(|key| key.changed);
        let expect = known.unwrap_or(Slot(0));
        self.run(set_key(by, key, expect, permissions, None))
    }

    fn uses_left(&self, token: TokenId) -> u32 {
        self.view().tokens[&token].uses_left
    }
}

#[test]
fn a_key_may_do_what_was_said_last() {
    let mut rig = Rig::new(1, 1, 1);
    let first = KeyView {
        permissions: Permissions::ALL,
        name: None,
        by: None,
        changed: Slot(0),
    };
    assert_eq!(rig.key(ADMIN), first);
    assert_eq!(rig.view().permissions(&SECOND), Permissions::NONE);

    let steps = [
        (Permissions::PUBLISH, Some("ci"), Some("ci")),
        (Permissions::READ, None, Some("ci")),
        (Permissions::READ, Some("reports"), Some("reports")),
        (Permissions::NONE, None, Some("reports")),
        (Permissions::ALL, None, Some("reports")),
    ];
    let mut expect = Slot(0);
    for (permissions, name, shown) in steps {
        let changed = rig.registry.next_slot();
        let name = name.map(str::to_owned);
        let command = set_key(ADMIN, SECOND, expect, permissions, name);
        assert_eq!(rig.run(command.clone()), Ok(Applied::SetKey { changed }));
        let view = KeyView {
            permissions,
            name: shown.map(str::to_owned),
            by: Some(KeyAuthor::Admin(ADMIN)),
            changed,
        };
        assert_eq!(rig.key(SECOND), view);
        assert_eq!(rig.view().permissions(&SECOND), permissions);
        // The same again changes nothing, whatever the admin saw.
        let before = rig.state_bytes();
        assert_eq!(rig.run(command), Ok(Applied::SetKey { changed }));
        let again = rig.set_key(ADMIN, SECOND, permissions);
        assert_eq!(again, Ok(Applied::SetKey { changed }));
        assert_eq!(rig.state_bytes(), before);
        expect = changed;
    }
    assert_eq!(rig.key(ADMIN), first);

    let long = |len: usize| Some("x".repeat(len));
    for name in [long(0), long(65)] {
        let command = set_key(ADMIN, THIRD, Slot(0), Permissions::READ, name);
        assert_eq!(rig.run(command), Err(Rejected::Invalid));
    }
    let command = set_key(ADMIN, THIRD, Slot(0), Permissions::READ, long(64));
    rig.run(command).expect("just short enough");
}

#[test]
fn a_late_copy_brings_no_revoked_key_back() {
    let mut rig = Rig::new(1, 1, 1);
    let let_in = set_key(ADMIN, SECOND, Slot(0), Permissions::ALL, None);
    rig.run(let_in.clone()).expect("set");
    let current = rig.registry.next_slot();
    rig.set_key(ADMIN, SECOND, Permissions::NONE)
        .expect("revoked");
    let late = rig.run(let_in.clone());
    assert_eq!(late, Err(Rejected::Changed { current }));
    assert_eq!(rig.view().permissions(&SECOND), Permissions::NONE);
    // An admin who has seen that lets it in again.
    rig.set_key(ADMIN, SECOND, Permissions::READ).expect("set");

    // One that nobody let in yet can be revoked too, in case that is still
    // on its way.
    let current = rig.registry.next_slot();
    let revoked = rig.set_key(ADMIN, THIRD, Permissions::NONE);
    assert_eq!(revoked, Ok(Applied::SetKey { changed: current }));
    let late = set_key(ADMIN, THIRD, Slot(0), Permissions::ALL, None);
    assert_eq!(rig.run(late), Err(Rejected::Changed { current }));
}

#[test]
fn some_key_always_belongs_to_an_admin() {
    let mut rig = Rig::new(1, 1, 1);
    let but_admin = Permissions::PUBLISH.union(Permissions::READ);
    for permissions in [Permissions::NONE, but_admin] {
        let outcome = rig.set_key(ADMIN, ADMIN, permissions);
        assert_eq!(outcome, Err(Rejected::LastAdmin));
    }
    // One that may do everything else is no admin.
    rig.set_key(ADMIN, SECOND, but_admin).expect("set");
    let outcome = rig.set_key(ADMIN, ADMIN, Permissions::NONE);
    assert_eq!(outcome, Err(Rejected::LastAdmin));
    // The first one can go once there is another, and then that one stays.
    rig.set_key(ADMIN, SECOND, Permissions::ADMIN).expect("set");
    rig.set_key(ADMIN, ADMIN, Permissions::NONE)
        .expect("another is there");
    assert_eq!(rig.key(ADMIN).by, Some(KeyAuthor::Admin(ADMIN)));
    let outcome = rig.set_key(SECOND, SECOND, but_admin);
    assert_eq!(outcome, Err(Rejected::LastAdmin));
    let outcome = rig.set_key(ADMIN, ADMIN, Permissions::ALL);
    assert_eq!(outcome, Err(Rejected::NotPermitted));
    rig.set_key(SECOND, ADMIN, Permissions::ALL).expect("set");
    assert_eq!(rig.key(ADMIN).by, Some(KeyAuthor::Admin(SECOND)));
}

#[test]
fn a_command_of_a_key_that_was_revoked_before_does_nothing() {
    let mut rig = Rig::new(1, 4, 3);
    rig.set_key(ADMIN, SECOND, Permissions::ALL).expect("set");
    let node = rig.changed(2);
    let but = SettingsChange {
        max_planned_moves: Some(1),
        ..SettingsChange::default()
    };
    let epoch = rig.epoch(rig.current());
    let stop = StopEvidence::Operator {
        key: SECOND,
        reason: "gone".to_owned(),
    };
    let mut commands = vec![
        token(SECOND, TOKEN, 5_000),
        Command::RevokeToken {
            by: SECOND,
            token: TOKEN,
        },
        set_key(SECOND, THIRD, Slot(0), Permissions::ALL, None),
        set_key(SECOND, SECOND, Slot(0), Permissions::ALL, None),
        update(2, node, weight(3), true),
        update(2, node, NodeChange::default(), true),
        drain(2, node, true),
        undrain(2, node),
        block(2, node, true),
        unblock(2, node),
        remove(2, node, true),
        set_config(Slot(0), but, true),
        rebalance(Slot(0)),
        promote(0, &[2]),
        demote(0, 1),
        cancel(Slot(0)),
        Command::StopSequencer {
            key: epoch.key,
            sequencer: epoch.sequencer,
            evidence: stop,
        },
        Command::AbandonEpoch {
            request_id: [1; 16],
            by: SECOND,
            key: epoch.key,
            sequencer: epoch.sequencer,
            members: epoch.replicas.clone(),
            waive_order: true,
            accept_loss: true,
            reason: "gone".to_owned(),
        },
        Command::ForceEnd {
            request_id: [2; 16],
            by: SECOND,
            key: epoch.key,
            expect: ExpectedState {
                phase: epoch.phase,
                version: None,
            },
            range: None,
            reviewed: None,
            gone: epoch.replicas.clone(),
            answers: Vec::new(),
            accept_loss: true,
            reason: "gone".to_owned(),
        },
    ];
    for command in &mut commands {
        *command = signed(SECOND, command.clone());
        assert_eq!(command.admin_key(), Some(SECOND));
    }
    // They were on their way when it was revoked, and come right after it.
    let expect = rig.key(SECOND).changed;
    let revoke = set_key(ADMIN, SECOND, expect, Permissions::READ, None);
    let mut other = rig.clone();
    other.run(revoke.clone()).expect("revoked");
    let from = rig.incarnation(1);
    let all = [revoke].into_iter().chain(commands).collect();
    let outcomes = rig.entry(Some(from), all).outcomes;
    assert!(outcomes[0].is_ok());
    for outcome in &outcomes[1..] {
        assert_eq!(*outcome, Err(Rejected::NotPermitted));
    }
    assert_eq!(rig.state_bytes(), other.state_bytes());
}

#[test]
fn the_tokens_of_an_admin_go_with_the_permission() {
    let mut rig = Rig::new(1, 1, 1);
    rig.set_key(ADMIN, SECOND, Permissions::ALL).expect("set");
    let (own, other) = (TokenId([1; 16]), TokenId([2; 16]));
    rig.run(token(SECOND, own, 5_000)).expect("token");
    rig.run(token(ADMIN, other, 5_000)).expect("token");
    assert_eq!(rig.view().tokens[&own].by, SECOND);
    rig.run(admit(own, 5_000, 2)).expect("admitted");

    // It may read no more, and that is no reason.
    let less = Permissions::ADMIN;
    rig.set_key(ADMIN, SECOND, less).expect("set");
    assert_eq!((rig.uses_left(own), rig.uses_left(other)), (2, 3));

    rig.set_key(ADMIN, SECOND, Permissions::READ).expect("set");
    assert_eq!((rig.uses_left(own), rig.uses_left(other)), (0, 3));
    let refused = rig.run(admit(own, 5_000, 3));
    assert_eq!(refused, Err(Rejected::TokenRefused));
    // The node that came with it before stays.
    assert!(rig.run(admit(own, 5_000, 2)).is_ok());
    // They do not come back with the permission.
    rig.set_key(ADMIN, SECOND, Permissions::ALL).expect("set");
    rig.run(token(SECOND, own, 5_000)).expect("a late copy");
    assert_eq!(rig.uses_left(own), 0);
    rig.run(admit(other, 5_000, 3)).expect("admitted");
}

#[test]
fn a_revoked_token_admits_nobody_and_stays_until_it_expires() {
    let mut rig = Rig::new(1, 1, 1);
    let revoke = Command::RevokeToken {
        by: ADMIN,
        token: TOKEN,
    };
    rig.run(token(ADMIN, TOKEN, 5_000)).expect("token");
    assert_eq!(rig.run(revoke.clone()), Ok(Applied::RevokeToken));
    let before = rig.state_bytes();
    assert_eq!(rig.run(revoke.clone()), Ok(Applied::RevokeToken));
    rig.run(token(ADMIN, TOKEN, 5_000)).expect("a late copy");
    assert_eq!(rig.state_bytes(), before);
    assert_eq!(rig.uses_left(TOKEN), 0);
    let refused = rig.run(admit(TOKEN, 5_000, 2));
    assert_eq!(refused, Err(Rejected::TokenRefused));

    rig.elapse(4_999);
    assert!(rig.view().tokens.contains_key(&TOKEN));
    rig.elapse(1);
    assert!(rig.view().tokens.is_empty());
    let late = rig.run(token(ADMIN, TOKEN, 5_000));
    assert_eq!(late, Err(Rejected::TokenRefused));
}

/// Whoever does not know what became of a creation revokes the token, and
/// the creation may come after that.
#[test]
fn a_token_that_is_revoked_before_it_is_made_admits_nobody() {
    let mut rig = Rig::new(1, 1, 1);
    rig.set_key(ADMIN, SECOND, Permissions::ALL).expect("set");
    rig.elapse(700);
    let revoke = |by| Command::RevokeToken { by, token: TOKEN };
    let stranger = rig.run(revoke(THIRD));
    assert_eq!(stranger, Err(Rejected::NotPermitted));
    assert!(rig.view().tokens.is_empty());
    assert_eq!(rig.run(revoke(SECOND)), Ok(Applied::RevokeToken));
    let until_ms = 700 + MAX_TOKEN_LIFE_MS;
    let noted = rig.view().tokens[&TOKEN];
    assert_eq!((noted.by, noted.uses_left), (SECOND, 0));
    assert_eq!((noted.roles, noted.expires_ms), (Roles::NONE, until_ms));

    // The longest that can have been asked for before.
    let creations = [
        token(ADMIN, TOKEN, 5_000),
        token(SECOND, TOKEN, until_ms),
        // Nobody asks for this, and it is what is on record.
        Command::TokenCreate {
            by: SECOND,
            token: TOKEN,
            secret_sha256: [0; 32],
            expires_ms: until_ms,
            uses: 0,
            roles: Roles::NONE,
        },
    ];
    let hold = |rig: &mut Rig| {
        let before = rig.state_bytes();
        for creation in &creations {
            let refused = rig.run(creation.clone());
            assert_eq!(refused, Err(Rejected::TokenRefused), "{creation:?}");
        }
        let refused = rig.run(admit(TOKEN, 5_000, 2));
        assert_eq!(refused, Err(Rejected::TokenRefused));
        assert_eq!(rig.state_bytes(), before);
    };
    hold(&mut rig);
    // Again it changes nothing, also not for how long that is on record.
    rig.tick(100).expect("tick");
    let before = rig.state_bytes();
    assert_eq!(rig.run(revoke(ADMIN)), Ok(Applied::RevokeToken));
    assert_eq!(rig.state_bytes(), before);

    rig.edit(|state| state.clock.time_ms = until_ms - 1);
    hold(&mut rig);
    rig.tick(1).expect("tick");
    assert!(rig.view().tokens.is_empty());
    // Now they have expired by themselves.
    for creation in &creations[..2] {
        let refused = rig.run(creation.clone());
        assert_eq!(refused, Err(Rejected::TokenRefused));
    }
}

#[test]
fn a_voter_makes_a_key_from_its_disk_one_of_an_admin() {
    let mut rig = Rig::new(1, 1, 1);
    let expect = Slot(0);
    let name = Some("reports".to_owned());
    let command = set_key(ADMIN, SECOND, expect, Permissions::READ, name.clone());
    rig.run(command).expect("set");
    let by = |id| {
        let (node, grant) = (NodeId(1), [id; 16]);
        Some(KeyAuthor::Node { node, grant })
    };

    // One that nobody knew may do nothing else, and lets itself do that.
    let changed = rig.registry.next_slot();
    let granted = rig.grant(1, 1, THIRD);
    assert_eq!(granted, Ok(Applied::NodeGrant { changed }));
    let view = KeyView {
        permissions: Permissions::ADMIN,
        name: None,
        by: by(1),
        changed,
    };
    assert_eq!(rig.key(THIRD), view);
    rig.set_key(THIRD, THIRD, Permissions::ALL).expect("set");
    assert_eq!(rig.key(THIRD).by, Some(KeyAuthor::Admin(THIRD)));

    // One that is known keeps what it has.
    let changed = rig.registry.next_slot();
    let granted = rig.grant(1, 2, SECOND);
    assert_eq!(granted, Ok(Applied::NodeGrant { changed }));
    let permissions = Permissions::ADMIN.union(Permissions::READ);
    let view = KeyView {
        permissions,
        name,
        by: by(2),
        changed,
    };
    assert_eq!(rig.key(SECOND), view);

    // And one of an admin stays as it is, while the grant is used up.
    let before = rig.view().keys.clone();
    let granted = rig.grant(1, 3, SECOND);
    assert_eq!(granted, Ok(Applied::NodeGrant { changed }));
    assert_eq!(rig.view().keys, before);
    assert_eq!(rig.grant(1, 3, SECOND), Err(Rejected::GrantUsed));

    // The keys that are lost can go now.
    rig.set_key(SECOND, ADMIN, Permissions::NONE)
        .expect("revoked");
    rig.set_key(SECOND, THIRD, Permissions::NONE)
        .expect("revoked");
    let refused = rig.set_key(SECOND, SECOND, Permissions::READ);
    assert_eq!(refused, Err(Rejected::LastAdmin));
}

#[test]
fn a_grant_counts_once_whatever_becomes_of_its_key() {
    let mut rig = super::voters::rig(3, 4);
    let used = |rig: &mut Rig| {
        let before = rig.state_bytes();
        // Whatever key it names now.
        for key in [SECOND, THIRD] {
            assert_eq!(rig.grant(2, 1, key), Err(Rejected::GrantUsed));
        }
        assert_eq!(rig.state_bytes(), before);
    };
    rig.grant(2, 1, SECOND).expect("granted");
    used(&mut rig);
    rig.set_key(ADMIN, SECOND, Permissions::NONE)
        .expect("revoked");
    used(&mut rig);
    assert_eq!(rig.view().permissions(&SECOND), Permissions::NONE);
    rig.boot(2);
    used(&mut rig);
    // The node wants to know this also when it could bring in no other.
    rig.set_state(2, NodeState::Draining);
    used(&mut rig);
    rig.set_state(2, NodeState::Active);
    rig.hand_votes(&[1, 3, 4]);
    used(&mut rig);
    assert_eq!(rig.grant(2, 2, SECOND), Err(Rejected::NotVoter));

    // Another node can have drawn the same, and another grant brings the key
    // back.
    rig.grant(3, 1, THIRD).expect("another grant");
    rig.grant(3, 2, SECOND).expect("another grant");
    assert_eq!(rig.view().permissions(&SECOND), Permissions::ADMIN);

    // It is still told who did it once the node is gone.
    rig.hand_votes(&[1, 4]);
    rig.set_key(ADMIN, SECOND, Permissions::NONE)
        .expect("revoked");
    rig.block(3, true).expect("blocked");
    rig.finish_all();
    rig.remove(3, true).expect("removed");
    let (node, grant) = (NodeId(3), [1; 16]);
    assert_eq!(rig.key(THIRD).by, Some(KeyAuthor::Node { node, grant }));
}

/// An operator who does not know which voter starts first leaves the key with
/// several, or a copy of a directory has a grant of its own. Whichever counts
/// first, the others are of a time before that.
#[test]
fn a_grant_from_before_the_key_was_changed_does_not_count() {
    let mut rig = super::voters::rig(3, 3);
    let left = rig.applied();
    rig.grant_left_at(left, 1, 1, SECOND).expect("granted");
    let refused = |rig: &mut Rig, seen, node, id| {
        let (before, current) = (rig.state_bytes(), rig.key(SECOND).changed);
        let outcome = rig.grant_left_at(seen, node, id, SECOND);
        assert_eq!(outcome, Err(Rejected::Changed { current }));
        assert_eq!(rig.state_bytes(), before);
    };
    // Also while the key is one of an admin, on another voter and the same.
    refused(&mut rig, left, 2, 1);
    refused(&mut rig, left, 1, 2);
    rig.set_key(ADMIN, SECOND, Permissions::NONE)
        .expect("revoked");
    let revoked = rig.key(SECOND).changed;
    for seen in [Slot(0), left, Slot(revoked.0 - 1)] {
        refused(&mut rig, seen, 2, 1);
        refused(&mut rig, seen, 1, 2);
    }
    // What was refused is not used up, and is refused for good.
    rig.boot(2);
    refused(&mut rig, left, 2, 1);
    // That it was used is all that a node is told of a used one.
    let again = rig.grant_left_at(left, 1, 1, SECOND);
    assert_eq!(again, Err(Rejected::GrantUsed));

    // An operator who knew of the revocation wants the key back, and a change
    // of another key is none of this one.
    rig.set_key(ADMIN, THIRD, Permissions::READ).expect("set");
    rig.grant_left_at(revoked, 2, 1, SECOND).expect("granted");
    assert_eq!(rig.view().permissions(&SECOND), Permissions::ADMIN);
}

#[test]
fn only_an_active_voter_brings_a_key_in() {
    let mut rig = super::voters::rig(3, 5);
    let before = rig.view().keys.clone();
    let hold = |rig: &mut Rig, node, refusal: Rejected| {
        assert_eq!(rig.grant(node, 1, SECOND), Err(refusal));
    };
    hold(&mut rig, 4, Rejected::NotVoter);
    // One that is to vote soon does not yet.
    let expect = rig.view().cluster.elected;
    rig.run(promote(expect.0, &[4])).expect("recorded");
    hold(&mut rig, 4, Rejected::NotVoter);
    rig.decide(&[1, 2, 3, 4]);
    rig.set_state(3, NodeState::Draining);
    let state = NodeState::Draining;
    hold(&mut rig, 3, Rejected::NodeIs { state });
    rig.block(2, true).expect("blocked");
    hold(&mut rig, 2, Rejected::NotPermitted);

    // Nobody speaks for another node or an earlier boot of its own.
    let command = |from| Command::NodeGrant {
        from,
        grant: [1; 16],
        key: SECOND,
        seen: Slot(0),
    };
    let earlier = rig.incarnation(4);
    let refused = rig.by(1, command(earlier));
    assert_eq!(refused, Err(Rejected::NotPermitted));
    let current = rig.boot(4);
    let refused = rig.apply(Some(current), command(earlier));
    assert_eq!(refused, Err(Rejected::NotPermitted));
    let refused = rig.apply(Some(earlier), command(earlier));
    let stale = Rejected::StaleIncarnation {
        current: Some(current.boot_slot),
    };
    assert_eq!(refused, Err(stale));
    assert_eq!(
        rig.apply(None, command(current)),
        Err(Rejected::NotPermitted)
    );
    assert_eq!(rig.view().keys, before);
    rig.apply(Some(current), command(current)).expect("granted");
}
