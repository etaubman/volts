//! Isolated checks for env-backed failpoint selection (`AtomicU8` cache) and in-process overrides.

use serial_test::serial;
use volts_storage::failpoint::{
    arm_failpoint, check, disarm_failpoint, reload_env_failpoint, FailPoint, FailPointCrash,
};

struct DisarmOnDrop;

impl Drop for DisarmOnDrop {
    fn drop(&mut self) {
        disarm_failpoint();
        std::env::remove_var("VOLTS_FAILPOINT");
        reload_env_failpoint();
    }
}

#[test]
fn failpoint_tags_fit_cached_selector() {
    for point in FailPoint::all() {
        assert!(((*point) as u8) < u8::MAX - 1, "tag for {point:?}");
    }
}

#[test]
#[serial]
fn each_env_failpoint_triggers_only_matching_check() {
    let _guard = DisarmOnDrop;
    disarm_failpoint();

    for point in FailPoint::all() {
        std::env::set_var("VOLTS_FAILPOINT", point.name());
        reload_env_failpoint();

        for other in FailPoint::all() {
            let result = check(*other);
            if *other == *point {
                assert!(
                    matches!(result, Err(FailPointCrash(p)) if p == *point),
                    "expected {point:?} armed, got {result:?}"
                );
            } else {
                assert!(
                    result.is_ok(),
                    "{other:?} should be inactive when {point:?} armed"
                );
            }
        }
    }
}

#[test]
#[serial]
fn arm_overrides_env_disarm_restores_env() {
    let _guard = DisarmOnDrop;
    disarm_failpoint();

    std::env::set_var("VOLTS_FAILPOINT", FailPoint::BeforeAppend.name());
    reload_env_failpoint();
    assert!(check(FailPoint::BeforeAppend).is_err());
    assert!(check(FailPoint::AfterAppend).is_ok());

    arm_failpoint(FailPoint::AfterAppend.name());
    assert!(check(FailPoint::AfterAppend).is_err());
    assert!(check(FailPoint::BeforeAppend).is_ok());

    disarm_failpoint();
    assert!(check(FailPoint::BeforeAppend).is_err());
    assert!(check(FailPoint::AfterAppend).is_ok());
}

#[test]
#[serial]
fn unknown_and_unset_env_trigger_none() {
    let _guard = DisarmOnDrop;
    disarm_failpoint();

    std::env::set_var("VOLTS_FAILPOINT", "not_a_real_failpoint");
    reload_env_failpoint();
    for point in FailPoint::all() {
        assert!(check(*point).is_ok(), "{point:?} should not fire");
    }

    std::env::remove_var("VOLTS_FAILPOINT");
    reload_env_failpoint();
    for point in FailPoint::all() {
        assert!(
            check(*point).is_ok(),
            "{point:?} should not fire when unset"
        );
    }
}
