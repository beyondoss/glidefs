use glidefs_kernels::wal_lock::{Hold, Mode, Slot, claim, observe};

#[test]
fn only_current_regular_files_protect_a_name() {
    for mask in 0..16 {
        let observed = |granted, parent| {
            observe(
                mask & 1 != 0,
                mask & 2 != 0,
                mask & 4 != 0,
                mask & 8 != 0,
                granted,
                parent,
            )
        };
        assert_eq!(observed(true, false) == Slot::Acquired, mask == 15);
        assert_eq!(observed(false, true) == Slot::Parent, mask == 15);
        assert_eq!(observed(false, false), Slot::Busy);
    }
}

#[test]
fn all_ownership_outcomes() {
    let slots = [Slot::Acquired, Slot::Parent, Slot::Busy];
    for mode in [Mode::Cold, Mode::Passive, Mode::Purge] {
        for primary in slots {
            for alternate in slots {
                let result = claim(mode, primary, alternate);
                let pair = [primary, alternate];
                let both = pair == [Slot::Acquired; 2];
                let warm = mode == Mode::Passive
                    && pair.contains(&Slot::Acquired)
                    && pair.contains(&Slot::Parent);
                assert_eq!(
                    result != Hold::Refuse,
                    both || warm,
                    "{mode:?} {pair:?} {result:?}"
                );
                assert_eq!(result == Hold::Both, both && mode == Mode::Purge);
                assert_eq!(result == Hold::Alternate, warm && primary == Slot::Parent);
            }
        }
    }
}
