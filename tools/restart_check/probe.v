module main

import base.errors
import os
import storage.journal
import syncdata.replica

const log_cfg = replica.ReplicatedLogConfig{
	max_entries:        16
	max_entry_bytes:    128
	max_nodes:          4
	max_snapshot_bytes: 1024
	journal:            journal.JournalConfig{
		durability:       .fsync_full
		checksum:         .crc32c
		recovery:         .strict_fail
		max_record_bytes: 4096
		max_total_bytes:  65536
	}
}

fn crash_cut() IError {
	println('READY')
	flush_stdout()
	_ = os.get_line()
	return error('crash cut returned without SIGKILL')
}

fn append_command(mut log replica.ReplicatedLog, index u64, term u64, command string) ! {
	payload := command.bytes()
	defer {
		unsafe { payload.free() }
	}
	mut entry := replica.new_log_entry(index, term, .command, payload)!
	defer {
		entry.destroy()
	}
	log.append(&entry)!
}

fn check_command(log &replica.ReplicatedLog, index u64, term u64, command string) ! {
	want := command.bytes()
	defer {
		unsafe { want.free() }
	}
	entry := log.entry_view(index)!
	assert entry.index == index && entry.term == term && entry.kind == .command
	assert entry.payload == want
}

fn checkpoint_prefix(mut log replica.ReplicatedLog) ! {
	voters := [u64(1), 2, 3]
	state_bytes := 'applied first command'.bytes()
	defer {
		unsafe {
			voters.free()
			state_bytes.free()
		}
	}
	mut members := replica.new_membership(voters, log_cfg.max_nodes)!
	defer {
		members.destroy()
	}
	mut snapshot := replica.new_replica_snapshot(1, 4, &members, state_bytes, log_cfg.max_snapshot_bytes)!
	defer {
		snapshot.destroy()
	}
	assert log.install_snapshot(&snapshot)!
}

fn run() ! {
	phase := os.args[1]
	path := '${os.args[2]}/raft.journal'
	defer {
		unsafe { path.free() }
	}
	mut log := replica.open_replicated_log_file(path, log_cfg)!
	defer {
		log.destroy()
	}
	if phase == 'write' {
		log.persist_vote(4, 2)!
		append_command(mut log, 1, 4, 'committed')!
		log.mark_committed(1)!
		append_command(mut log, 2, 4, 'uncommitted suffix')!
		return crash_cut()
	}
	assert log.last_index() == 2
	if phase == 'recover' {
		assert log.persisted_current_term() == 4 && log.persisted_voted_for() == 2
		// mark_committed is volatile; the durable commit floor comes from a snapshot.
		assert log.commit_index() == 0
		check_command(&log, 1, 4, 'committed')!
		// In Raft, a durable but uncommitted suffix survives locally and can be replaced.
		check_command(&log, 2, 4, 'uncommitted suffix')!
		log.persist_vote(5, 3)!
		log.truncate_from(2)!
		append_command(mut log, 2, 5, 'replacement')!
		log.mark_committed(1)!
		checkpoint_prefix(mut log)!
		return crash_cut()
	}
	assert phase == 'verify'
	assert log.persisted_current_term() == 5 && log.persisted_voted_for() == 3
	assert log.snapshot_index() == 1 && log.snapshot_term() == 4 && log.commit_index() == 1
	check_command(&log, 2, 5, 'replacement')!
	if _ := log.truncate_from(1) {
		return error('recovered snapshot prefix could be truncated')
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == replica.err_committed_truncation
	}
}

fn main() {
	run() or {
		eprintln(err.msg())
		errors.destroy_error(err)
		exit(1)
	}
}
