/-
  ZeroCDC/AxiomAudit.lean

  Exhaustive kernel-level axiom audit for EVERY top-level theorem declared across
  the active ZeroCDC read-only Lean 4 verification suite (`ZeroCDC.ReadOnlyOrdering`,
  `ZeroCDC.ReadOnlyRecovery`, `ZeroCDC.ReadOnlyCoverage`, `ZeroCDC.ReadOnlyRestart`,
  `ZeroCDC.ReadOnlyExample`, `ZeroCDC.ReadOnlyMirror` and `ZeroCDC.ReadOnlyTraversal`).

  `scripts/run_lean.sh` automatically extracts every `theorem` declaration across
  `specs/lean/ZeroCDC/*.lean` (excluding this file), asserts exact set equality
  with the `#print axioms` entries below, and verifies that EVERY theorem depends
  strictly on a subset of `{propext, Classical.choice, Quot.sound}` (or no axioms).
-/
import ZeroCDC

/-! ## Read-only reference, ReadOnlyOrdering -/
#print axioms ZeroCDC.ReadOnly.since
#print axioms ZeroCDC.ReadOnly.high_mono
#print axioms ZeroCDC.ReadOnly.reserved_above
#print axioms ZeroCDC.ReadOnly.reserved_before
#print axioms ZeroCDC.ReadOnly.reservation_order
#print axioms ZeroCDC.ReadOnly.reservation_unique
#print axioms ZeroCDC.ReadOnly.successor_covers_threats
#print axioms ZeroCDC.ReadOnly.incomplete_reentry_held
#print axioms ZeroCDC.ReadOnly.publication_converges
#print axioms ZeroCDC.ReadOnly.timeout_does_not_fence
#print axioms ZeroCDC.ReadOnly.delayed_publication_regresses

/-! ## Read-only reference, ReadOnlyRecovery -/
#print axioms ZeroCDC.ReadOnly.sweep_move
#print axioms ZeroCDC.ReadOnly.frozen_pass_ends
#print axioms ZeroCDC.ReadOnly.frozen_pass_crosses
#print axioms ZeroCDC.ReadOnly.recurring_crossing
#print axioms ZeroCDC.ReadOnly.insert_bounded
#print axioms ZeroCDC.ReadOnly.insert_refines
#print axioms ZeroCDC.ReadOnly.enqueue_preserves
#print axioms ZeroCDC.ReadOnly.completing_generation_preserves
#print axioms ZeroCDC.ReadOnly.independent_routes
#print axioms ZeroCDC.ReadOnly.fold_min_le
#print axioms ZeroCDC.ReadOnly.fold_min_le_mem
#print axioms ZeroCDC.ReadOnly.le_fold_max
#print axioms ZeroCDC.ReadOnly.mem_le_fold_max
#print axioms ZeroCDC.ReadOnly.span_refines
#print axioms ZeroCDC.ReadOnly.obligation_insert_bounded
#print axioms ZeroCDC.ReadOnly.obligation_insert_refines
#print axioms ZeroCDC.ReadOnly.obligation_insertList_bounded
#print axioms ZeroCDC.ReadOnly.obligation_insertList_refines
#print axioms ZeroCDC.ReadOnly.obligation_merge_bounded
#print axioms ZeroCDC.ReadOnly.obligation_merge_refines
#print axioms ZeroCDC.ReadOnly.completing_obligation_preserves
#print axioms ZeroCDC.ReadOnly.independent_route_obligations
#print axioms ZeroCDC.ReadOnly.immediate_enrollment
#print axioms ZeroCDC.ReadOnly.every_eligible_route
#print axioms ZeroCDC.ReadOnly.targeted_sibling
#print axioms ZeroCDC.ReadOnly.targeted_revisit
#print axioms ZeroCDC.ReadOnly.targeted_match
#print axioms ZeroCDC.ReadOnly.stale_response
#print axioms ZeroCDC.ReadOnly.successor_survives
#print axioms ZeroCDC.ReadOnly.rollback_disables_skip
#print axioms ZeroCDC.ReadOnly.no_revoked_attempt
#print axioms ZeroCDC.ReadOnly.every_removal_charged
#print axioms ZeroCDC.ReadOnly.retry_removal_no_double_charge
#print axioms ZeroCDC.ReadOnly.exact_sound
#print axioms ZeroCDC.ReadOnly.fingerprint_sound
#print axioms ZeroCDC.ReadOnly.latest_step
#print axioms ZeroCDC.ReadOnly.latest_origin
#print axioms ZeroCDC.ReadOnly.last_bounded
#print axioms ZeroCDC.ReadOnly.latest_monotone
#print axioms ZeroCDC.ReadOnly.same_order_same_packet
#print axioms ZeroCDC.ReadOnly.attempt_read
#print axioms ZeroCDC.ReadOnly.effect_origin
#print axioms ZeroCDC.ReadOnly.reentry_effect_bound
#print axioms ZeroCDC.ReadOnly.forced_read_after_acceptance
#print axioms ZeroCDC.ReadOnly.comparison_supported
#print axioms ZeroCDC.ReadOnly.current_covered
#print axioms ZeroCDC.ReadOnly.skip_covered
#print axioms ZeroCDC.ReadOnly.obligation_preserved
#print axioms ZeroCDC.ReadOnly.flight_released
#print axioms ZeroCDC.ReadOnly.flight_completes
#print axioms ZeroCDC.ReadOnly.flight_clears
#print axioms ZeroCDC.ReadOnly.no_send_keeps_free
#print axioms ZeroCDC.ReadOnly.pending_survives
#print axioms ZeroCDC.ReadOnly.protected_payload_available
#print axioms ZeroCDC.ReadOnly.protected_dispatch
#print axioms ZeroCDC.ReadOnly.dispatch_processed
#print axioms ZeroCDC.ReadOnly.applicable_effect
#print axioms ZeroCDC.ReadOnly.fresh_crossing
#print axioms ZeroCDC.ReadOnly.fresh_visit
#print axioms ZeroCDC.ReadOnly.settled_choice
#print axioms ZeroCDC.ReadOnly.chosen_positive
#print axioms ZeroCDC.ReadOnly.chosen_effect
#print axioms ZeroCDC.ReadOnly.chosen_payload
#print axioms ZeroCDC.ReadOnly.shared_effect_payload
#print axioms ZeroCDC.ReadOnly.quiet_winner_converges
#print axioms ZeroCDC.ReadOnly.member_or_agreement
#print axioms ZeroCDC.ReadOnly.forced_correction
#print axioms ZeroCDC.ReadOnly.shared_single_request
#print axioms ZeroCDC.ReadOnly.shared_membership_repair
#print axioms ZeroCDC.ReadOnly.shared_recurring_repair
#print axioms ZeroCDC.ReadOnly.transfer_preserves_successor
#print axioms ZeroCDC.ReadOnly.transfer_requires_authority
#print axioms ZeroCDC.ReadOnly.transfer_arms_uncertainty
#print axioms ZeroCDC.ReadOnly.uncertainty_clears_on_read
#print axioms ZeroCDC.ReadOnly.invalidate_stops_old_attempt
#print axioms ZeroCDC.ReadOnly.unique_read
#print axioms ZeroCDC.ReadOnly.shared_uncertainty_repair
#print axioms ZeroCDC.ReadOnly.dispatch_absent_always_charges_one
#print axioms ZeroCDC.ReadOnly.before_effect_no_uncertain
#print axioms ZeroCDC.ReadOnly.before_effect_releases_tentative
#print axioms ZeroCDC.ReadOnly.retry_no_double_charge
#print axioms ZeroCDC.ReadOnly.retry_rejects_mismatched_packet
#print axioms ZeroCDC.ReadOnly.ambiguous_keeps_charge
#print axioms ZeroCDC.ReadOnly.run_retry_matches_ledger
#print axioms ZeroCDC.ReadOnly.maybe_applied_commits_charge
#print axioms ZeroCDC.ReadOnly.dispatch_preserves_ledger
#print axioms ZeroCDC.ReadOnly.before_effect_preserves_ledger
#print axioms ZeroCDC.ReadOnly.maybe_applied_preserves_ledger
#print axioms ZeroCDC.ReadOnly.confirm_preserves_ledger
#print axioms ZeroCDC.ReadOnly.dispute_suppresses_coverage
#print axioms ZeroCDC.ReadOnly.dispute_arms_revisit
#print axioms ZeroCDC.ReadOnly.dispute_keeps_running_without_cap
#print axioms ZeroCDC.ReadOnly.dispute_batch_streak_not_item_count
#print axioms ZeroCDC.ReadOnly.dispute_streak_holds_at_cap
#print axioms ZeroCDC.ReadOnly.clean_batch_resets_streak
#print axioms ZeroCDC.ReadOnly.cbw_skip_preserves_reversion_and_verification
#print axioms ZeroCDC.ReadOnly.pass_delete_cap_blocks_excess_before_effect
#print axioms ZeroCDC.ReadOnly.dispatch_with_pass_cap_preserves_ledger
#print axioms ZeroCDC.ReadOnly.two_pass_suspect_requires_second_pass
#print axioms ZeroCDC.ReadOnly.dispute_after_apply_preserves_cell
#print axioms ZeroCDC.ReadOnly.subpass_recurring
#print axioms ZeroCDC.ReadOnly.deferred_follow_preserves_revisit
#print axioms ZeroCDC.ReadOnly.idle_suffix_wrong
#print axioms ZeroCDC.ReadOnly.disabled_timer_stays_wrong
#print axioms ZeroCDC.ReadOnly.early_repair_can_lose
#print axioms ZeroCDC.ReadOnly.early_enumeration_misses_orphan
#print axioms ZeroCDC.ReadOnly.permanent_rejection_cannot_repair
#print axioms ZeroCDC.ReadOnly.endless_interference
#print axioms ZeroCDC.ReadOnly.constant_digest_misses_edit
#print axioms ZeroCDC.ReadOnly.selected_queue_drains

/-! ## A run satisfying the read-only service assumptions -/
#print axioms ZeroCDC.ReadOnly.Example.phases
#print axioms ZeroCDC.ReadOnly.Example.step
#print axioms ZeroCDC.ReadOnly.Example.read_at
#print axioms ZeroCDC.ReadOnly.Example.dispatch
#print axioms ZeroCDC.ReadOnly.Example.transfer
#print axioms ZeroCDC.ReadOnly.Example.crossing
#print axioms ZeroCDC.ReadOnly.Example.recurring
#print axioms ZeroCDC.ReadOnly.Example.quiet
#print axioms ZeroCDC.ReadOnly.Example.inhabited_service
#print axioms ZeroCDC.ReadOnly.Example.shared_recovery
#print axioms ZeroCDC.ReadOnly.Example.service_without_quiet

/-! ## Progress of deferred ordinary reads -/
#print axioms ZeroCDC.ReadOnly.Pacing.credit_bound
#print axioms ZeroCDC.ReadOnly.Pacing.service_decreases
#print axioms ZeroCDC.ReadOnly.Pacing.eventually_out
#print axioms ZeroCDC.ReadOnly.Pacing.finite_wait
#print axioms ZeroCDC.ReadOnly.Pacing.shared_turn
#print axioms ZeroCDC.ReadOnly.Pacing.detach_forever

/-! ## Ordered nomination, rechecks and durable recovery -/
#print axioms ZeroCDC.ReadOnly.Coverage.mem_insertSorted
#print axioms ZeroCDC.ReadOnly.Coverage.insertSorted_strict
#print axioms ZeroCDC.ReadOnly.Coverage.mem_sortedKeys
#print axioms ZeroCDC.ReadOnly.Coverage.sortedKeys_strict
#print axioms ZeroCDC.ReadOnly.Coverage.Prefix.nodup
#print axioms ZeroCDC.ReadOnly.Coverage.takeKeys_prefix
#print axioms ZeroCDC.ReadOnly.Coverage.Prefix.pruned
#print axioms ZeroCDC.ReadOnly.Coverage.Earlier.weaken
#print axioms ZeroCDC.ReadOnly.Coverage.Pruned.append
#print axioms ZeroCDC.ReadOnly.Coverage.Prefix.before
#print axioms ZeroCDC.ReadOnly.Coverage.Prefix.restore
#print axioms ZeroCDC.ReadOnly.Coverage.union_prefix
#print axioms ZeroCDC.ReadOnly.Coverage.below_upper
#print axioms ZeroCDC.ReadOnly.Coverage.upper_le
#print axioms ZeroCDC.ReadOnly.Coverage.nominee_prefix
#print axioms ZeroCDC.ReadOnly.Coverage.clip_safe
#print axioms ZeroCDC.ReadOnly.Coverage.merge_prefix
#print axioms ZeroCDC.ReadOnly.Coverage.source_in_prefix
#print axioms ZeroCDC.ReadOnly.Coverage.recheck_iff
#print axioms ZeroCDC.ReadOnly.Coverage.remaining_keys
#print axioms ZeroCDC.ReadOnly.Coverage.page_progress
#print axioms ZeroCDC.ReadOnly.Coverage.no_tail_loss
#print axioms ZeroCDC.ReadOnly.Coverage.crossed_key
#print axioms ZeroCDC.ReadOnly.Coverage.source_or_lookup
#print axioms ZeroCDC.ReadOnly.Coverage.answer_known
#print axioms ZeroCDC.ReadOnly.Coverage.retained_name
#print axioms ZeroCDC.ReadOnly.Coverage.unknown_retains_page
#print axioms ZeroCDC.ReadOnly.Coverage.crossing_installs
#print axioms ZeroCDC.ReadOnly.Coverage.forced_transfer
#print axioms ZeroCDC.ReadOnly.Coverage.absent_recheck
#print axioms ZeroCDC.ReadOnly.Coverage.seed_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.installed_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.overflow_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.opening_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.commit_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.receipt_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.step_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.trace_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.suppress_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.until_renewal
#print axioms ZeroCDC.ReadOnly.Coverage.still_covered
#print axioms ZeroCDC.ReadOnly.Coverage.next_progress
#print axioms ZeroCDC.ReadOnly.Coverage.deferred_live_renewed
#print axioms ZeroCDC.ReadOnly.Coverage.renewal_outcome
#print axioms ZeroCDC.ReadOnly.Coverage.deferred_insertion
#print axioms ZeroCDC.ReadOnly.Coverage.commit_head
#print axioms ZeroCDC.ReadOnly.Coverage.commit_tail
#print axioms ZeroCDC.ReadOnly.Coverage.history_steps
#print axioms ZeroCDC.ReadOnly.Coverage.history_fair
#print axioms ZeroCDC.ReadOnly.Coverage.local_tail_witness
#print axioms ZeroCDC.ReadOnly.Coverage.interior_witness
#print axioms ZeroCDC.ReadOnly.Coverage.profile_update_independent
#print axioms ZeroCDC.ReadOnly.Coverage.profile_step_accounted
#print axioms ZeroCDC.ReadOnly.Coverage.trailing_batch_no_exclude
#print axioms ZeroCDC.ReadOnly.Coverage.drain_none_no_exclude
#print axioms ZeroCDC.ReadOnly.Pacing.turn_rank
#print axioms ZeroCDC.ReadOnly.Pacing.turn_ends
#print axioms ZeroCDC.ReadOnly.Pacing.shared_turn_per
#print axioms ZeroCDC.ReadOnly.Pacing.reclaim_requires_depth_drop
#print axioms ZeroCDC.ReadOnly.Pacing.nonretiring_step_preserves_credit

#print axioms ZeroCDC.ReadOnly.Mirror.step
#print axioms ZeroCDC.ReadOnly.Mirror.read_at
#print axioms ZeroCDC.ReadOnly.Mirror.pending
#print axioms ZeroCDC.ReadOnly.Mirror.no_invalidation
#print axioms ZeroCDC.ReadOnly.Mirror.only_attempt
#print axioms ZeroCDC.ReadOnly.Mirror.recurring_suppression
#print axioms ZeroCDC.ReadOnly.Mirror.charged_once
#print axioms ZeroCDC.ReadOnly.Mirror.inhabited_mirror

#print axioms ZeroCDC.ReadOnly.Traversal.progress
#print axioms ZeroCDC.ReadOnly.Traversal.opening_after
#print axioms ZeroCDC.ReadOnly.Traversal.eventual_sample
#print axioms ZeroCDC.ReadOnly.Traversal.retained_inventory
#print axioms ZeroCDC.ReadOnly.Traversal.names_present
#print axioms ZeroCDC.ReadOnly.Traversal.scope_of_names
#print axioms ZeroCDC.ReadOnly.Traversal.crossing_read
#print axioms ZeroCDC.ReadOnly.Traversal.confirmed_absence
#print axioms ZeroCDC.ReadOnly.Traversal.recovery_commit
#print axioms ZeroCDC.ReadOnly.Traversal.membership
#print axioms ZeroCDC.ReadOnly.Traversal.live_visibility
#print axioms ZeroCDC.ReadOnly.Traversal.drained_inventory
#print axioms ZeroCDC.ReadOnly.Traversal.shared_scan
#print axioms ZeroCDC.ReadOnly.Traversal.Visit.visits
#print axioms ZeroCDC.ReadOnly.Traversal.Visit.actual_recovery
#print axioms ZeroCDC.ReadOnly.Traversal.Hidden.missed_winner
#print axioms ZeroCDC.ReadOnly.Traversal.valid_forward_satisfies_timely
#print axioms ZeroCDC.ReadOnly.Traversal.valid_forward_not_absence
#print axioms ZeroCDC.ReadOnly.Traversal.valid_forward_strict_order
