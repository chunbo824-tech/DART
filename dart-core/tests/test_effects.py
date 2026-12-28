"""Tests for the pure DART Effect retry gate (P1 v0.5, section 8.3)."""

import copy
import math
import unittest

from dart_core.effects import (
    ALLOW,
    CONFIRMED_EFFECTIVE,
    RECONCILE,
    retry_decision,
)


def make_effect(**overrides):
    effect = {
        "outcome": "unknown",
        "old_cannot_apply": False,
        "dedupe_until": None,
        "operation_key": "op-key-1",
        "params_digest": "sha256:" + "a" * 64,
    }
    effect.update(overrides)
    return effect


class OutcomeBranchTests(unittest.TestCase):
    def test_result_vocabulary(self):
        self.assertEqual(
            (CONFIRMED_EFFECTIVE, ALLOW, RECONCILE),
            ("confirmed_effective", "allow", "reconcile"),
        )

    def test_prepared_never_authorized_is_allowed(self):
        effect = make_effect(outcome="prepared")
        self.assertEqual(retry_decision(effect, 100), ALLOW)
        self.assertEqual(retry_decision(effect, 100, acceptance_deadline=150), ALLOW)

    def test_prepared_allows_regardless_of_other_evidence_fields(self):
        effect = make_effect(
            outcome="prepared",
            old_cannot_apply=True,
            dedupe_until=0,
        )
        self.assertEqual(retry_decision(effect, 1_000_000), ALLOW)

    def test_effective_returns_confirmed_effective_first(self):
        cases = [
            ("bare effective", make_effect(outcome="effective"), 100, None),
            (
                "old_cannot_apply and valid dedupe",
                make_effect(
                    outcome="effective",
                    old_cannot_apply=True,
                    dedupe_until=200,
                ),
                100,
                150,
            ),
            (
                "expired dedupe",
                make_effect(outcome="effective", dedupe_until=50),
                100,
                40,
            ),
            (
                "non-finite dedupe",
                make_effect(outcome="effective", dedupe_until=math.inf),
                100,
                math.inf,
            ),
        ]
        for label, effect, now, deadline in cases:
            with self.subTest(label):
                self.assertEqual(
                    retry_decision(effect, now, acceptance_deadline=deadline),
                    CONFIRMED_EFFECTIVE,
                )

    def test_unknown_without_evidence_reconciles(self):
        effect = make_effect()
        self.assertEqual(retry_decision(effect, 100), RECONCILE)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), RECONCILE
        )

    def test_unknown_old_cannot_apply_alone_reconciles(self):
        # "Old can no longer apply" is not evidence that the old call had no
        # effect; without known_ineffective the second branch cannot pass.
        effect = make_effect(old_cannot_apply=True)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), RECONCILE
        )

    def test_known_ineffective_requires_old_cannot_apply(self):
        effect = make_effect(outcome="known_ineffective", old_cannot_apply=False)
        self.assertEqual(retry_decision(effect, 100), RECONCILE)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), RECONCILE
        )

    def test_known_ineffective_with_old_cannot_apply_allows(self):
        effect = make_effect(outcome="known_ineffective", old_cannot_apply=True)
        self.assertEqual(retry_decision(effect, 100), ALLOW)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=None), ALLOW
        )

    def test_known_ineffective_allows_even_with_expired_dedupe(self):
        effect = make_effect(
            outcome="known_ineffective",
            old_cannot_apply=True,
            dedupe_until=50,
        )
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), ALLOW
        )

    def test_valid_same_key_dedupe_allows_and_keeps_unknown(self):
        effect = make_effect(outcome="unknown", dedupe_until=200)
        before = copy.deepcopy(effect)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), ALLOW
        )
        self.assertEqual(effect, before)
        self.assertEqual(effect["outcome"], "unknown")

    def test_known_ineffective_with_open_dedupe_also_allows(self):
        # The dedupe branch is independent of the negative-evidence branch.
        effect = make_effect(
            outcome="known_ineffective",
            old_cannot_apply=False,
            dedupe_until=200,
        )
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), ALLOW
        )


class DedupeWindowBoundaryTests(unittest.TestCase):
    def test_window_must_cover_latest_external_acceptance(self):
        cases = [
            ("covered", 150, 200, ALLOW),
            ("just inside", 199.999, 200, ALLOW),
            ("deadline equals expiry", 200, 200, RECONCILE),
            ("deadline just beyond expiry", 200.001, 200, RECONCILE),
            ("deadline far beyond expiry", 1000, 200, RECONCILE),
        ]
        for label, deadline, until, expected in cases:
            with self.subTest(label):
                effect = make_effect(dedupe_until=until)
                self.assertEqual(
                    retry_decision(effect, 100, acceptance_deadline=deadline),
                    expected,
                )

    def test_window_must_be_open_at_decision_time(self):
        cases = [
            ("open", 100, 200, ALLOW),
            # Window still open, but the deadline (150) is now in the past.
            (
                "last instant before expiry with expired deadline",
                199.999,
                200,
                RECONCILE,
            ),
            ("at expiry", 200, 200, RECONCILE),
            ("just after expiry", 200.001, 200, RECONCILE),
            ("long after expiry", 1000, 200, RECONCILE),
        ]
        for label, now, until, expected in cases:
            with self.subTest(label):
                effect = make_effect(dedupe_until=until)
                self.assertEqual(
                    retry_decision(effect, now, acceptance_deadline=150),
                    expected,
                )

    def test_local_time_inside_window_is_not_enough(self):
        # The worker dequeues at now=150 while the window is open until 200,
        # but the external system may still accept at 230. The window does not
        # cover actual acceptance, so the gate must not allow.
        effect = make_effect(dedupe_until=200)
        self.assertEqual(
            retry_decision(effect, 150, acceptance_deadline=230), RECONCILE
        )

    def test_authorized_then_queued_past_window_reconciles(self):
        # Authorized at 100 (acceptance deadline 150, window until 200); the
        # worker only wakes at 210, after the window has expired.
        effect = make_effect(dedupe_until=200)
        self.assertEqual(
            retry_decision(effect, 210, acceptance_deadline=150), RECONCILE
        )

    def test_missing_acceptance_bound_reconciles(self):
        effect = make_effect(dedupe_until=200)
        self.assertEqual(retry_decision(effect, 100), RECONCILE)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=None), RECONCILE
        )

    def test_trusted_deadline_before_now_with_open_window_reconciles(self):
        # A trusted deadline in the past is evidence that this dispatch expired;
        # even a still-open window must not allow a new dispatch.
        effect = make_effect(dedupe_until=200)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=90), RECONCILE
        )
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=99.999), RECONCILE
        )

    def test_acceptance_deadline_equal_to_now_with_open_window_allows(self):
        effect = make_effect(dedupe_until=200)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=100), ALLOW
        )

    def test_old_window_with_past_deadline_reconciles_for_all_non_effective_outcomes(
        self,
    ):
        cases = [
            make_effect(outcome="unknown", dedupe_until=200),
            make_effect(
                outcome="known_ineffective",
                old_cannot_apply=False,
                dedupe_until=200,
            ),
        ]
        for effect in cases:
            with self.subTest(outcome=effect["outcome"]):
                self.assertEqual(
                    retry_decision(effect, 100, acceptance_deadline=99),
                    RECONCILE,
                )
                # A still-open window does not rescue an expired deadline.
                self.assertEqual(
                    retry_decision(effect, 150, acceptance_deadline=120),
                    RECONCILE,
                )

    def test_non_finite_values_never_pass_the_dedupe_branch(self):
        cases = [
            ("infinite window", make_effect(dedupe_until=math.inf), 100, 150),
            ("nan window", make_effect(dedupe_until=math.nan), 100, 150),
            (
                "negative infinite window",
                make_effect(dedupe_until=-math.inf),
                100,
                150,
            ),
            ("infinite deadline", make_effect(dedupe_until=200), 100, math.inf),
            ("nan deadline", make_effect(dedupe_until=200), 100, math.nan),
            (
                "negative infinite deadline",
                make_effect(dedupe_until=200),
                100,
                -math.inf,
            ),
            ("nan now", make_effect(dedupe_until=200), math.nan, 150),
            ("infinite now", make_effect(dedupe_until=200), math.inf, 150),
            (
                "negative infinite now",
                make_effect(dedupe_until=200),
                -math.inf,
                150,
            ),
        ]
        for label, effect, now, deadline in cases:
            with self.subTest(label):
                self.assertEqual(
                    retry_decision(effect, now, acceptance_deadline=deadline),
                    RECONCILE,
                )

    def test_integer_and_float_timestamps_share_the_same_boundary_rules(self):
        effect = make_effect(dedupe_until=200)
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=199), ALLOW
        )
        self.assertEqual(
            retry_decision(effect, 100.0, acceptance_deadline=200.0), RECONCILE
        )
        self.assertEqual(
            retry_decision(effect, 200, acceptance_deadline=199.0), RECONCILE
        )


class InputValidationTests(unittest.TestCase):
    def test_effect_must_be_a_mapping(self):
        for bad in (None, [], "effect", 1, ("outcome", "unknown"), object()):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    retry_decision(bad, 100)

    def test_outcome_must_be_a_known_string(self):
        effect = make_effect()
        del effect["outcome"]
        with self.assertRaises(TypeError):
            retry_decision(effect, 100)
        for bad in (None, 1, b"unknown", ["unknown"]):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    retry_decision(make_effect(outcome=bad), 100)
        for bad in ("done", "ineffective", "UNKNOWN", "effective ", ""):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    retry_decision(make_effect(outcome=bad), 100)

    def test_old_cannot_apply_must_be_bool(self):
        for bad in (0, 1, "true", "false", None, []):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    retry_decision(
                        make_effect(
                            outcome="known_ineffective", old_cannot_apply=bad
                        ),
                        100,
                        acceptance_deadline=150,
                    )

    def test_dedupe_until_must_be_a_real_number_or_none(self):
        for bad in ("200", True, [200], {"t": 200}, object()):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    retry_decision(make_effect(dedupe_until=bad), 100)

    def test_identity_fields_must_be_non_blank_strings(self):
        for field in ("operation_key", "params_digest"):
            for bad in (None, 1, b"abc", ["x"], {"x": "y"}):
                with self.subTest(field=field, bad=bad):
                    with self.assertRaises(TypeError):
                        retry_decision(make_effect(**{field: bad}), 100)
            for bad in ("", "   ", "\t\n"):
                with self.subTest(field=field, bad=bad):
                    with self.assertRaises(ValueError):
                        retry_decision(make_effect(**{field: bad}), 100)
            effect = make_effect()
            del effect[field]
            with self.subTest(field=field, bad="<missing>"):
                with self.assertRaises(TypeError):
                    retry_decision(effect, 100)

    def test_now_must_be_a_real_number(self):
        for bad in (None, "100", True, [100], object()):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    retry_decision(make_effect(outcome="prepared"), bad)

    def test_acceptance_deadline_must_be_a_real_number_or_none(self):
        for bad in ("200", True, [200], {"t": 200}, object()):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    retry_decision(
                        make_effect(dedupe_until=200),
                        100,
                        acceptance_deadline=bad,
                    )

    def test_acceptance_deadline_is_keyword_only(self):
        with self.assertRaises(TypeError):
            retry_decision(make_effect(dedupe_until=200), 100, 150)

    def test_malformed_effect_is_rejected_even_when_effective(self):
        with self.assertRaises(TypeError):
            retry_decision(
                make_effect(outcome="effective", old_cannot_apply=1), 100
            )
        effect = make_effect(outcome="effective")
        del effect["operation_key"]
        with self.assertRaises(TypeError):
            retry_decision(effect, 100)

    def test_missing_evidence_fields_use_conservative_defaults(self):
        effect = make_effect()
        del effect["old_cannot_apply"]
        del effect["dedupe_until"]
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), RECONCILE
        )
        effect["outcome"] = "known_ineffective"
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), RECONCILE
        )
        effect["outcome"] = "prepared"
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), ALLOW
        )

    def test_extra_keys_are_ignored(self):
        effect = make_effect(
            outcome="effective", effect_id="e-1", note="late receipt"
        )
        self.assertEqual(retry_decision(effect, 100), CONFIRMED_EFFECTIVE)
        effect = make_effect(
            dedupe_until=200, effect_id="e-1", authorization_id="auth-1"
        )
        self.assertEqual(
            retry_decision(effect, 100, acceptance_deadline=150), ALLOW
        )

    def test_inputs_are_not_mutated_and_decision_is_repeatable(self):
        effect = make_effect(dedupe_until=200)
        before = copy.deepcopy(effect)
        first = retry_decision(effect, 100, acceptance_deadline=150)
        second = retry_decision(effect, 100, acceptance_deadline=150)
        self.assertEqual((first, second), (ALLOW, ALLOW))
        self.assertEqual(effect, before)
        self.assertEqual(effect["outcome"], "unknown")


if __name__ == "__main__":
    unittest.main()
