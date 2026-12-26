//! What clients may do, and what becomes of the tokens of those who may no
//! longer make any.

use autobus_core::id::{Permissions, TokenId};
use autobus_core::registry::{
    ExpectedState, KeyView, MAX_TOKEN_LIFE_MS, NodeChange, SettingsChange, StopEvidence,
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

fn token(by: ClientKey, token: TokenId, expires_ms: u64) -> Command {
    Command::TokenCreate {
        by,
        token,
        secret_sha256: [8; 32],
        expires_ms,
        uses: 3,
        roles: Roles::ALL,
    }
}

fn admit(token: TokenId, expires_ms: u64, key: u8) -> Command {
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
            by: Some(ADMIN),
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
    assert_eq!(rig.key(ADMIN).by, Some(ADMIN));
    let outcome = rig.set_key(SECOND, SECOND, but_admin);
    assert_eq!(outcome, Err(Rejected::LastAdmin));
    let outcome = rig.set_key(ADMIN, ADMIN, Permissions::ALL);
    assert_eq!(outcome, Err(Rejected::NotPermitted));
    rig.set_key(SECOND, ADMIN, Permissions::ALL).expect("set");
    assert_eq!(rig.key(ADMIN).by, Some(SECOND));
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
