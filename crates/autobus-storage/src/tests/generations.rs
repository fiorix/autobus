use super::*;

fn boot_in(generation: u8, slot: u64) -> StoreOp {
    StoreOp::BeginBoot(Incarnation {
        generation: GenerationId([generation; 16]),
        ..boot(slot)
    })
}

fn open(d: &Memory, checkpoint_bytes: usize) -> Store {
    d.crash();
    let cfg = Config {
        checkpoint_bytes,
        ..config()
    };
    d.open(cfg).unwrap()
}

// The ID of the later one is the smaller one and the larger one in turn, and
// the journal is replaced all the time, or never.
#[test]
fn a_store_does_not_go_back_to_a_generation_that_it_has_left() {
    for (first, second, third) in [(5, 3, 8), (5, 8, 3)] {
        for checkpoint_bytes in [1, 1 << 20] {
            let d = Memory::default();
            let boots = |generation, slot| {
                let mut s = open(&d, checkpoint_bytes);
                call(&mut s, boot_in(generation, slot))
            };
            let refused = Err(StoreError::GenerationOver);
            boots(first, 1).unwrap();
            boots(first, 5).unwrap();
            boots(second, 9).unwrap();
            for slot in [5, 6, 20] {
                assert_eq!(boots(first, slot), refused);
            }
            boots(second, 12).unwrap();
            boots(third, 14).unwrap();
            assert_eq!(boots(first, 30), refused);
            assert_eq!(boots(second, 30), refused);
            boots(third, 30).unwrap();
        }
    }
}

// The change counts with the first boot that is on record, and a refusal
// leaves the store as it was.
#[test]
fn a_generation_is_left_once_a_boot_in_another_one_is_on_record() {
    let d = Memory::default();
    call(&mut open(&d, 1 << 20), boot_in(5, 1)).unwrap();
    let mut s = open(&d, 1 << 20);
    s.submit(boot_in(8, 9), NOW).unwrap();
    drop(s);
    let mut s = open(&d, 1 << 20);
    call(&mut s, boot_in(5, 5)).unwrap();
    drop(s);
    call(&mut open(&d, 1 << 20), boot_in(8, 9)).unwrap();
    let mut s = open(&d, 1 << 20);
    assert_eq!(
        call(&mut s, boot_in(5, 12)),
        Err(StoreError::GenerationOver)
    );
    call(&mut s, boot_in(8, 12)).unwrap();
}
