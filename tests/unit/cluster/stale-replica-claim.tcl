# Regression tests backported from valkey-io/valkey#5807. The same-shard
# stale check must accept current claims from replicas without slots after
# a stale primary claim, while still rejecting stale claims from slot owners.

set ::CLUSTERMSG_TYPE_PING 0
set ::CLUSTERMSG_TYPE_MEET 2

# Build a header-only cluster packet. An empty primary_name makes it a
# primary claim; otherwise it claims to be a replica of primary_name.
proc create_cluster_msg {type sender_name sender_port sender_cport config_epoch primary_name extra_flags} {
    set CLUSTER_NAMELEN 40
    set CLUSTER_SLOTS 16384
    set NET_IP_STR_LEN 46
    set CLUSTER_NODE_PRIMARY 1
    set CLUSTER_NODE_REPLICA 2

    set role [expr {$primary_name eq {} ? $CLUSTER_NODE_PRIMARY : $CLUSTER_NODE_REPLICA}]

    set packet ""
    append packet "RCmb"
    append packet [binary format I 0]                      ;# totlen, patched below
    append packet [binary format S 1]                      ;# ver
    append packet [binary format S $sender_port]           ;# port
    append packet [binary format S $type]                  ;# type
    append packet [binary format S 0]                      ;# count
    append packet [binary format W 0]                      ;# currentEpoch
    append packet [binary format W $config_epoch]          ;# configEpoch
    append packet [binary format W 0]                      ;# offset
    append packet [string range "${sender_name}[string repeat "\x00" $CLUSTER_NAMELEN]" 0 [expr {$CLUSTER_NAMELEN - 1}]]
    append packet [string repeat "\x00" [expr {$CLUSTER_SLOTS / 8}]] ;# myslots
    append packet [string range "${primary_name}[string repeat "\x00" $CLUSTER_NAMELEN]" 0 [expr {$CLUSTER_NAMELEN - 1}]]
    append packet [string repeat "\x00" $NET_IP_STR_LEN]   ;# myip
    append packet [binary format S 0]                      ;# extensions
    append packet [string repeat "\x00" 30]                ;# notused1
    append packet [binary format S 0]                      ;# pport
    append packet [binary format S $sender_cport]          ;# cport
    append packet [binary format S [expr {$role | $extra_flags}]]
    append packet [binary format c 0]                      ;# state
    append packet [binary format ccc 0 0 0]                ;# mflags
    return [string replace $packet 4 7 [binary format I [string length $packet]]]
}

proc send_to_cluster_bus {id packet} {
    set sock [socket 127.0.0.1 [expr {[srv -$id port] + 10000}]]
    fconfigure $sock -translation binary -buffering none -blocking 1
    puts -nonewline $sock $packet
    flush $sock
    close $sock
}

proc view_primary_of {obs node_idx} {
    set node [cluster_get_node_by_id $obs $::cid($node_idx)]
    return [dict get $node slaveof]
}

proc view_has_flag {obs node_idx flag} {
    set node [cluster_get_node_by_id $obs $::cid($node_idx)]
    return [expr {[lsearch -exact [dict get $node flags] $flag] != -1}]
}

proc send_msg_from {obs type from_idx config_epoch primary_name} {
    set port [srv -$from_idx port]
    send_to_cluster_bus $obs [create_cluster_msg $type $::cid($from_idx) $port \
        [expr {$port + 10000}] $config_epoch $primary_name 0]
}

# R0 is the primary, R1 and R2 are its replicas.
start_cluster 1 2 {tags {external:skip cluster tls:skip}} {
    set p 0
    set x 1
    set y 2
    for {set i 0} {$i < 3} {incr i} {
        set ::cid($i) [R $i cluster myid]
    }

    foreach type [list $::CLUSTERMSG_TYPE_MEET $::CLUSTERMSG_TYPE_PING] {
        test "Replica without slots is adopted after a stale primary claim (type $type)" {
            wait_for_condition 100 50 {
                [view_primary_of $p $x] eq $::cid($p)
            } else {
                fail "X is not a replica of P in P's view"
            }

            # A primary claim with an epoch above any epoch P knows, as a node
            # sends it after a configEpoch collision before CLUSTER REPLICATE.
            set epoch [expr {[CI $p cluster_current_epoch] + 5}]
            pause_process [srv -$x pid]
            send_msg_from $p $type $x $epoch {}
            wait_for_condition 100 50 {
                [view_has_flag $p $x master]
            } else {
                fail "stale primary claim was not applied"
            }
            assert_equal $epoch [dict get [cluster_get_node_by_id $p $::cid($x)] config_epoch]
            resume_process [srv -$x pid]

            # X's own replica claims carry P's epoch, which is lower.
            wait_for_condition 100 50 {
                [view_primary_of $p $x] eq $::cid($p)
            } else {
                fail "P does not adopt X as a replica again"
            }
        }
    }

    test "Stale replica claim from a primary with slots is still ignored" {
        set e [dict get [cluster_get_node_by_id $y $::cid($p)] config_epoch]
        pause_process [srv -$p pid]
        R $x cluster failover takeover
        wait_for_condition 100 50 {
            [view_has_flag $y $x master] &&
            [dict get [cluster_get_node_by_id $y $::cid($x)] config_epoch] > $e &&
            [s -$y master_port] == [srv -$x port]
        } else {
            fail "X did not take over in Y's view"
        }
        assert_equal 1 [view_has_flag $y $p master]
        assert_equal $e [dict get [cluster_get_node_by_id $y $::cid($p)] config_epoch]

        # X's claim from before the takeover: a replica of P at P's epoch.
        set loglines [count_log_lines -$y]
        set subreplica [count_log_message -$y "I'm a sub-replica"]
        send_msg_from $y $::CLUSTERMSG_TYPE_PING $x $e $::cid($p)
        wait_for_log_messages -$y [list "*Ignore stale message from $::cid($x)*"] $loglines 100 50
        assert_equal 1 [view_has_flag $y $x master]
        assert_equal [srv -$x port] [s -$y master_port]
        assert_equal $subreplica [count_log_message -$y "I'm a sub-replica"]

        resume_process [srv -$p pid]
        wait_for_condition 100 50 {
            [s -$p role] eq {slave}
        } else {
            fail "old primary did not become a replica"
        }
    }
}
