//! Process group probe parsing and leader reap policy tests.

use super::super::process::{
    UnreapedGroupProbe, can_reap_unreaped_leader, parse_ps_group_probe_output,
};

#[test]
fn parse_ps_group_probe_output_classifies_leader_and_member_states() {
    assert_eq!(
        parse_ps_group_probe_output(100, "  100   100 S+\n  101   100 S\n"),
        UnreapedGroupProbe::LeaderAlive
    );
    // BSD/macOS secondary `X` flag means traced/debugged, not zombie.
    assert_eq!(
        parse_ps_group_probe_output(100, "  100   100 SX+\n"),
        UnreapedGroupProbe::LeaderAlive
    );
    assert_eq!(
        parse_ps_group_probe_output(100, "  100   100 Z+\n  101   100 S\n"),
        UnreapedGroupProbe::LeaderZombieGroupAlive
    );
    assert_eq!(
        parse_ps_group_probe_output(100, "  100   100 Z\n"),
        UnreapedGroupProbe::ReadyToReap
    );
    // Full `ps -A -o pid=,pgid=,stat=` output with kernel/init and unrelated PGIDs is filtered.
    assert_eq!(
        parse_ps_group_probe_output(
            100,
            "    0     0 Ss\n    1     1 Ss\n  100   100 Z+\n  200   200 S\n"
        ),
        UnreapedGroupProbe::ReadyToReap
    );
    // Missing leader, empty output, malformed rows, or duplicate leader rows fail closed.
    assert_eq!(
        parse_ps_group_probe_output(100, ""),
        UnreapedGroupProbe::Unavailable
    );
    assert_eq!(
        parse_ps_group_probe_output(100, "  101   100 S\n"),
        UnreapedGroupProbe::Unavailable
    );
    assert_eq!(
        parse_ps_group_probe_output(100, "  PID  PGID STAT\n  100   100 Z\n"),
        UnreapedGroupProbe::Unavailable
    );
    assert_eq!(
        parse_ps_group_probe_output(100, "  100   100 Z\n  100   100 Z\n"),
        UnreapedGroupProbe::Unavailable
    );
    assert_eq!(
        parse_ps_group_probe_output(0, "  0   0 Z\n"),
        UnreapedGroupProbe::Unavailable
    );
}

#[test]
fn can_reap_unreaped_leader_fails_closed_for_unavailable_on_unix() {
    assert!(can_reap_unreaped_leader(UnreapedGroupProbe::ReadyToReap));

    #[cfg(unix)]
    {
        assert!(!can_reap_unreaped_leader(UnreapedGroupProbe::Unavailable));
        assert!(!can_reap_unreaped_leader(UnreapedGroupProbe::LeaderAlive));
        assert!(!can_reap_unreaped_leader(
            UnreapedGroupProbe::LeaderZombieGroupAlive
        ));
    }

    #[cfg(not(unix))]
    {
        assert!(can_reap_unreaped_leader(UnreapedGroupProbe::Unavailable));
        assert!(can_reap_unreaped_leader(UnreapedGroupProbe::LeaderAlive));
        assert!(can_reap_unreaped_leader(
            UnreapedGroupProbe::LeaderZombieGroupAlive
        ));
    }
}
