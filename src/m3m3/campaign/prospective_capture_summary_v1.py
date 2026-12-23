"""Incremental capture telemetry derived from immutable task transitions and outcomes."""
from __future__ import annotations

from collections import Counter, defaultdict


_RECORDED = {"OUTCOME_RECORDED", "DATASET_RECORDED"}
_ACTIVE = ("DISCOVERED", "WAITING_REFERENCE", "WAITING_HORIZON", "OBSERVABLE")


class ProspectiveCaptureSummaryV1:
    def __init__(self, horizons):
        self.horizons = horizons
        self.boundary = None
        self.transition_sequence = 0
        self.observation_sequence = 0
        self.outcome_counts = Counter()
        self.states = Counter()
        self.horizon_states = defaultdict(Counter)
        self.linked = defaultdict(Counter)
        self.scheduled = Counter()
        self.due = Counter()
        self.rounded_due = Counter()
        self.tokens = set()
        self.horizon_tokens = defaultdict(set)
        self.days = set()
        self.decision_counts = Counter()
        self.risk_counts = Counter()

    def _discover(self, row):
        horizon = row["horizon_seconds"]
        self.scheduled[horizon] += 1
        self.horizon_tokens[horizon].add(row["token_address"])
        # Discovery persists one task per horizon for each decision atomically.
        if horizon == self.horizons[0]:
            self.tokens.add(row["token_address"])
            self.days.add(row["decision_evaluated_at_utc"][:10])
            self.decision_counts[row["analytical_decision"]] += 1
            self.risk_counts[row["risk_decision"]] += 1

    def _move(self, horizon, state, increment):
        self.states[state] += increment
        self.horizon_states[horizon][state] += increment

    def refresh(self, state, outcomes, boundary):
        head = outcomes.observation_head
        boot = self.boundary is None
        initial_status = {}
        while self.observation_sequence < head:
            for sequence, _, _, observation_id, status in outcomes.observation_headers_after(self.observation_sequence, head):
                self.outcome_counts[status] += 1
                self.observation_sequence = sequence
                if boot:
                    initial_status[observation_id] = status
        if boot:
            for row in state.summary_tasks():
                self._discover(row)
                horizon = row["horizon_seconds"]
                self._move(horizon, row["state"], 1)
                self.linked[horizon][initial_status.get(row["observation_id"])] += 1
            self.transition_sequence = state.transition_head
            self.due.update(state.due_between(None, boundary, rounded=False))
            self.rounded_due.update(state.due_between(None, boundary, rounded=True))
        else:
            for row in state.summary_transitions_after(self.transition_sequence, self.boundary):
                horizon = row["horizon_seconds"]
                if row["from_state"] is None:
                    self._discover(row)
                    self.due[horizon] += row["exact_due"]
                    self.rounded_due[horizon] += row["rounded_due"]
                else:
                    self._move(horizon, row["from_state"], -1)
                self._move(horizon, row["to_state"], 1)
                before, after = row["previous_observation_id"], row["observation_id"]
                if before != after:
                    if before is not None:
                        self.linked[horizon][outcomes.observation_status(before)] -= 1
                    if after is not None:
                        self.linked[horizon][outcomes.observation_status(after)] += 1
                self.transition_sequence = row["transition_sequence"]
            if self.boundary != boundary:
                lower, upper = sorted((self.boundary, boundary))
                operation = Counter.update if self.boundary < boundary else Counter.subtract
                operation(self.due, state.due_between(lower, upper, rounded=False))
                operation(self.rounded_due, state.due_between(lower, upper, rounded=True))
        self.boundary = boundary

    @property
    def scheduler_pending(self) -> int:
        return sum(self.states[key] for key in _ACTIVE)

    def stats(self, state):
        return {
            "decisions_discovered": self.scheduled[self.horizons[0]],
            "horizons_scheduled": self.scheduled.total(),
            "counts_by_state": {key: count for key, count in sorted(self.states.items()) if count},
            "by_horizon": {str(horizon): {
                "scheduled": count, "due": self.rounded_due[horizon],
                "recorded": sum(self.horizon_states[horizon][key] for key in _RECORDED),
                "missing": self.horizon_states[horizon]["MISSING_INPUT"],
            } for horizon, count in self.scheduled.items()},
            "scheduler_backlog": self.scheduler_pending + self.states["OUTCOME_RECORDED"],
            "oldest_due_age_seconds": state.oldest_due_age(self.boundary),
            "cursor_sequence": state.cursor_sequence,
            "dataset_builds": state.next_dataset_build_number - 1,
        }

    def sufficiency(self):
        by_horizon = {}
        for horizon in self.horizons:
            due, counts = self.due[horizon], self.linked[horizon]
            covered = counts["COMPLETE"] + counts["PARTIAL"]
            by_horizon[str(horizon)] = {
                "scheduled": self.scheduled[horizon], "due": due,
                "complete": counts["COMPLETE"], "partial": counts["PARTIAL"], "missing": counts["MISSING_INPUT"],
                "coverage_ratio": covered / due if due else 0.0,
                "unique_tokens": len(self.horizon_tokens[horizon]), "unique_decisions": self.scheduled[horizon],
            }
        return by_horizon, {
            "unique_decisions": self.scheduled[self.horizons[0]],
            "unique_tokens": len(self.tokens), "unique_evaluation_days": len(self.days),
            "temporal_range": {"first_day": min(self.days, default=None), "last_day": max(self.days, default=None)},
            "decision_distribution": dict(self.decision_counts), "risk_distribution": dict(self.risk_counts),
        }
