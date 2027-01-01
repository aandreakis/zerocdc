"""Run small independent experiments, insisting on the declared TLC outcome."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

ROOT = Path("specs/tla")
JAR = Path(".tools/tla2tools.jar")
SHA = "b6cd3c359d6b9f5ee8af6699fb8e0e87606cbbff644954fbe79fd8f4b68da6f7"


class Cases(dict):
    def __setitem__(self, label, case):
        if label in self:
            raise ValueError(f"duplicate TLC case {label}")
        super().__setitem__(label, case)


CASES = Cases()


def register(module, invariants, mutations):
    CASES[module] = (module, "none", "", invariants, "", 0, "")
    for mutant, name in mutations.items():
        assert name in invariants.split()
        CASES[mutant] = (module, mutant, "", name, "", 12, name)


register("ZeroCdcReadOnly", "Checkpoint Scope Coverage Receipt Dominance", {
    "early": "Checkpoint", "scope": "Scope", "join": "Coverage",
    "revision": "Coverage", "revisit": "Coverage", "baseline": "Coverage",
    "ack": "Receipt", "delete": "Dominance"})
register("ZeroCdcReadOnlyGuards",
         "Protected Successor AllTails FreshRequest Revocation Reentry Winning Allowance Known "
         "NoRefundAfterWire NoDoubleCharge PreEffectNoUncertain", {
             "evict": "Protected", "successor": "Successor", "tail": "AllTails",
             "stale": "FreshRequest", "revoke": "Revocation", "reset": "Reentry",
             "success": "Winning", "spend": "Allowance", "unknown": "Known",
             "refundWire": "NoRefundAfterWire", "doubleCharge": "NoDoubleCharge",
             "preEffectPollutes": "PreEffectNoUncertain"})
register("ZeroCdcReadOnlyEvidence", "Payload Membership Authorized Ordered Matched", {
    "partial": "Payload", "digest": "Payload", "invisible": "Membership",
    "alias": "Authorized", "standby": "Authorized", "empty": "Authorized",
    "preserve": "Authorized", "hint": "Authorized", "filtered": "Authorized",
    "regress": "Ordered", "tie": "Matched"})
register("ZeroCdcReadOnlyMerge", "Complete Correct Checked Unique", {
    "tailS": "Complete", "tailM": "Complete", "skip": "Complete",
    "trust": "Checked", "repeat": "Unique", "ignoreReturn": "Correct"})
register("ZeroCdcReadOnlyRevisit", "Preserve Renew", {
    "noVisit": "Renew", "both": "Renew", "clearEqual": "Renew",
    "missReopen": "Renew", "eraseRow": "Preserve"})
register("ZeroCdcReadOnlySelection", "Drained Ready", {
    "premature": "Drained", "busyFreeze": "Ready"})
CASES["selection"] = ("ZeroCdcReadOnlySelection", "none", "", "", "Starts", 0, "")
for mutation in ("tableOnly", "refill", "waitTrailing"):
    CASES[mutation] = ("ZeroCdcReadOnlySelection", mutation, "", "", "Starts", 13, "Starts")
register("ZeroCdcReadOnlyPace", "Paced Independent Atomic PerRouteCap SkippedNotLost", {
    "eager": "Paced", "anyFull": "Independent", "skipPage": "Atomic",
    "sharedCap": "PerRouteCap", "dropSkipped": "SkippedNotLost"})
CASES["pace"] = ("ZeroCdcReadOnlyPace", "none", "", "", "Returns", 0, "")
for mutation in ("waitHeld", "spin", "rejoin"):
    CASES[mutation] = ("ZeroCdcReadOnlyPace", mutation, "", "", "Returns", 13, "Returns")
register("ZeroCdcReadOnlySpace", "Checkpoint ReclaimRetires", {
    "skipProtected": "Checkpoint", "clearOnFail": "ReclaimRetires"})
CASES["space"] = ("ZeroCdcReadOnlySpace", "none", "", "", "Returns", 0, "")
for change in ("abortProtected", "refillBeforeRetry", "earlyRelease", "abortOnBackoff"):
    CASES[change] = ("ZeroCdcReadOnlySpace", change, "", "", "Returns", 13, "Returns")
register("ZeroCdcReadOnlyReject", "Quarantine Isolated Scope Coverage Preserved", {
    "startup": "Quarantine", "running": "Quarantine", "broadcast": "Scope",
    "firstOnly": "Quarantine", "transient": "Quarantine", "override": "Quarantine",
    "retain": "Quarantine", "unsafeResume": "Isolated", "noRepair": "Coverage",
    "lower": "Preserved", "erase": "Preserved"})
register("ZeroCdcReadOnlyRetry", "OnlyNew OnlyMatch Truth NoGuess ReceiptId Busy", {
    "mismatch": "OnlyMatch", "duplicate": "OnlyMatch",
    "retryNew": "OnlyNew", "oldPending": "Truth",
    "loseId": "ReceiptId", "fakeReject": "NoGuess", "lateSubmit": "Busy"})
register("ZeroCdcReadOnlyMembership", "Once NoLoss Checked Forced Settles", {
    "repeatLive": "Once", "dropPresent": "NoLoss", "missAbsent": "Checked",
    "skipForced": "Forced", "omitNext": "Settles"})
register("ZeroCdcReadOnlyResume", "Safe Preserve Eligible", {
    "policyEscape": "Safe", "unused": "Safe", "lostSpend": "Preserve",
    "broaden": "Safe", "noEdit": "Eligible"})
register("ZeroCdcReadOnlyEmpty", "Protected Scoped", {
    "missPage": "Protected", "rescind": "Protected", "missEnd": "Protected", "onlySelf": "Protected", "volatile": "Protected",
    "oldSlot": "Protected", "rangeEmpty": "Scoped", "allHeld": "Scoped"})
register("ZeroCdcReadOnlyOrders", "Independent Durable Held NoSkip", {
    "couple": "Independent", "stall": "Independent", "leak": "Durable",
    "reuse": "Durable", "wrap": "Durable", "credit": "NoSkip", "forgetHold": "Held"})
register("ZeroCdcReadOnlySession", "Released NoEvidence Rejection PreserveRepair", {
    "lazy": "Released", "dirty": "Released", "absence": "NoEvidence",
    "maskRejection": "Rejection", "resendAll": "PreserveRepair", "dropWork": "PreserveRepair"})
register("ZeroCdcReadOnlyAttach", "Imported Stopped Independent Untouched Attached", {
    "losePeak": "Imported", "overwrite": "Imported", "foreignOrder": "Stopped",
    "missMax": "Stopped", "crossRoute": "Independent", "chargeAttach": "Untouched",
    "ackAttach": "Untouched", "earlyUse": "Attached"})
register("ZeroCdcReadOnlyReceipt", "Owned Accurate DisputeNoCert TrailingNoExclude", {
    "any": "Accurate", "key": "Accurate", "ignore": "Accurate", "lost": "Accurate",
    "wrongOwner": "Owned", "certOnDispute": "DisputeNoCert",
    "dropDisputeRevisit": "DisputeNoCert", "trailingExclude": "TrailingNoExclude"})
register("ZeroCdcReadOnlyProfiles", "ProfileSound ForwardFresh", {
    "wrongProfile": "ProfileSound", "forwardStale": "ForwardFresh",
    "forwardSeed": "ForwardFresh", "catchupUnionSeq": "ProfileSound"})
register("ZeroCdcReadOnlyQueueOrder", "OrderedDelivery ExactSetNoFullCoverage NoStaleProfile", {
    "replaceFirstWaiting": "OrderedDelivery",
    "boundingBoxCoverage": "ExactSetNoFullCoverage",
    "staleInactiveProfile": "NoStaleProfile"})
register("ZeroCdcReadOnlyFastForward", "NoPhantomOnPreserve HealsRollback NoSelfDispute", {
    "allowInsert": "NoPhantomOnPreserve",
    "dropVerifyRevisit": "HealsRollback",
    "ignoreBusy": "NoSelfDispute"})
register("ZeroCdcV2CoreConvergence",
         "SuppressionJustified PreserveAbsenceClean EmptyGuardHolds NoSharedClobber", {
             "clearPendingOnRecover": "SuppressionJustified",
             "suppressDuringPendingRecover": "SuppressionJustified",
             "cleanOnBootstrapSpill": "SuppressionJustified",
             "keepWaitingOnPreserveAbsence": "PreserveAbsenceClean",
             "dispatchDeleteWhileEmptyHeld": "EmptyGuardHolds",
             "sharedBaselineClobber": "NoSharedClobber"})
CASES["v2CoreLive"] = ("ZeroCdcV2CoreConvergence", "none", "", "", "Converges", 0, "")
for mutation in ("clearPendingOnRecover", "suppressDuringPendingRecover",
                 "cleanOnBootstrapSpill"):
    CASES[mutation + "Live"] = ("ZeroCdcV2CoreConvergence", mutation, "", "",
                                "Converges", 13, "Converges")
register("ZeroCdcV2OutboxDelivery",
         "OutboxOrdered NoLostFlight SpendBounded "
         "NoRefundedPacketOnWire AppliedRemovalCharged PassCapBounded", {
             "reverseOutboxOrder": "OutboxOrdered",
             "dropAmbiguousInFlight": "NoLostFlight",
             "staleWorkerDeletesNewFlight": "NoLostFlight",
             "refundAfterUncertain": "SpendBounded",
             "refundAfterTransmit": "NoRefundedPacketOnWire",
             "omitRemovalCharge": "AppliedRemovalCharged",
             "bypassPassDeleteCap": "PassCapBounded"})
CASES["v2OutboxLive"] = ("ZeroCdcV2OutboxDelivery", "none", "", "", "OutboxDelivers", 0, "")
CASES["dropRetryOnLossLive"] = ("ZeroCdcV2OutboxDelivery", "dropRetryOnLoss", "", "",
                                "OutboxDelivers", 13, "OutboxDelivers")
register("ZeroCdcV2OverflowAndJobs",
         "CertifiedMeansDelivered TrailingNeverTaints JobScopeImmutable", {
             "skipSpilledKeyOnRefresh": "CertifiedMeansDelivered",
             "unsortedExactResume": "CertifiedMeansDelivered",
             "cbwSkipDirtySink": "CertifiedMeansDelivered",
             "cbwSkipWhileWaiting": "CertifiedMeansDelivered",
             "cbwSyncViolation": "CertifiedMeansDelivered",
             "bumpProtectedDrainOrd": "CertifiedMeansDelivered",
             "dropScanningDispute": "CertifiedMeansDelivered",
             "taintFromTrailingDispute": "TrailingNeverTaints",
             "batchWideDisputeTaint": "TrailingNeverTaints",
             "overwriteConflictingJobId": "JobScopeImmutable"})
CASES["v2JobsLive"] = ("ZeroCdcV2OverflowAndJobs", "none", "", "", "JobEventuallyCompletes", 0, "")
for mutation in ("starveJobWithOrdinary", "cancelWithoutEvaluate"):
    CASES[mutation] = ("ZeroCdcV2OverflowAndJobs", mutation, "", "",
                       "JobEventuallyCompletes", 13, "JobEventuallyCompletes")
register("ZeroCdcReadOnlyRestart", "Debt Legacy Retry Scoped Issued", {
    "missUpgrade": "Debt", "oldCert": "Legacy", "retryAttach": "Retry",
    "readerLeak": "Scoped", "payExclude": "Issued"})
register("ZeroCdcReadOnlyComposed", "Covered Checked", {
    "loseTail": "Covered", "loseInterior": "Covered", "skipExcluded": "Covered",
    "loseSuccessor": "Covered", "oldReply": "Covered", "forgetReopen": "Covered",
    "trustGap": "Checked"})
CASES["composed"] = ("ZeroCdcReadOnlyComposed", "none", "", "", "Settles", 0, "")
for mutation in ("loseTail", "loseInterior", "skipExcluded", "loseSuccessor"):
    CASES[mutation + "Live"] = ("ZeroCdcReadOnlyComposed", mutation, "", "",
                                "Settles", 13, "Settles")
CASES["coverage"] = ("ZeroCdcReadOnlyComposed", "none", "", "Replay", "", 12, "Replay")
register("ZeroCdcReadOnlyDrain",
         "Conserved Exact Preserved ObligationCovers UncertainScoped DedupRecovery", {
             "pressure": "Conserved", "widen": "Exact", "forget": "Preserved",
             "dropRangeEdge": "ObligationCovers", "shrinkUncertain": "UncertainScoped",
             "dupRecovery": "DedupRecovery"})
CASES["drain"] = ("ZeroCdcReadOnlyDrain", "none", "", "", "Returns", 0, "")
for mutation in ("rearm", "retryLoop"):
    CASES[mutation] = ("ZeroCdcReadOnlyDrain", mutation, "", "", "Returns", 13, "Returns")
for mode in ("managed", "forced", "off"):
    properties = "Coverage " + ("Converges" if mode != "off" else "NoPromise")
    CASES[mode] = ("ZeroCdcReadOnlyLive", "none", mode, "", properties, 0, "")
    label = "sibling" if mode == "forced" else mode + "Sibling"
    CASES[label] = ("ZeroCdcReadOnlyLive", "sibling", mode, "", "Coverage", 13, "Coverage")
for mode, mutation, prop in (("forced", "force", "Converges"),
                             ("managed", "forgetPacket", "Converges"),
                             ("off", "implicitRefresh", "NoPromise")):
    CASES[mutation] = ("ZeroCdcReadOnlyLive", mutation, mode, "", prop, 13, prop)
CASES["progress"] = ("ZeroCdcReadOnlyProgress", "none", "", "", "FairPage", 0, "")
CASES["hot"] = ("ZeroCdcReadOnlyProgress", "hot", "", "", "FairPage", 13, "FairPage")
CASES["silent"] = ("ZeroCdcReadOnlyLive", "none", "off", "NeverWrong", "", 12, "NeverWrong")
CASES["seed"] = ("ZeroCdcReadOnly", "none", "", "SeedCrash", "", 12, "SeedCrash")


def check_trace(path, states, refresh):
    rendered = json.dumps(states, indent=2, sort_keys=True) + "\n"
    if refresh:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(rendered)
    elif not path.is_file() or path.read_text() != rendered:
        raise SystemExit(f"{path} differs from the model trace. Inspect the model before "
                         "running bash scripts/run_tla.sh --refresh-traces")


def run(label, force, refresh):
    module, mutant, mode, inv, prop, expected, name = CASES[label]
    spec = ROOT / (module + ".tla")
    cfg = f'SPECIFICATION Spec\nCHECK_DEADLOCK FALSE\nCONSTANT Mutation = "{mutant}"\n'
    if mode:
        cfg += f'CONSTANT Mode = "{mode}"\n'
    if inv:
        cfg += "INVARIANT " + inv + "\n"
    if prop:
        cfg += "PROPERTY " + prop + "\n"
    export = label in ("silent", "seed", "coverage")
    digest = hashlib.sha256(spec.read_bytes() + cfg.encode() + Path(__file__).read_bytes()
                            + java + SHA.encode()).hexdigest()
    stamp = Path(".tools") / ("tlc-" + label)
    if not force and not export and stamp.is_file() and stamp.read_text() == digest:
        print(label, "unchanged, verified locally", flush=True)
        return
    with tempfile.TemporaryDirectory(dir=".tools") as tmp:
        folder = Path(tmp)
        shutil.copy(spec, folder)
        (folder / "run.cfg").write_text(cfg)
        cmd = ["java", "-XX:+UseSerialGC", "-Xmx384m", "-cp", str(JAR.resolve()), "tlc2.TLC",
               "-workers", "1", "-noGenerateSpecTE", "-config", "run.cfg", "-fp", "0", "-seed", "1"]
        if export:
            cmd.extend(["-dumpTrace", "json", "trace.json"])
        start = time.monotonic()
        p = subprocess.run(cmd + [module], cwd=folder, text=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=180)
        out = p.stdout
        counts = re.findall(r'([\d,]+) states generated, ([\d,]+) distinct states found', out)
        message = {0: "Model checking completed. No error has been found.",
                   12: f"Invariant {name} is violated.", 13: f"Temporal property {name} was violated."}
        if p.returncode != expected or message[expected] not in out or not counts:
            raise SystemExit(f"{label} expected ({expected},{name}) got {p.returncode}\n{out[:2800]}\n{out[-1600:]}")
        if expected == 13 and prop != name:
            raise SystemExit("A temporal mutation must check exactly its declared property")
        if export:
            trace = json.loads((folder / "trace.json").read_text())
            path = Path("fixtures/readonly") / (label + ".json")
            states = [row[1] for row in trace["counterexample"]["state"]]
            check_trace(path, states, refresh)
        print(f"{label}: ({expected},{name or 'clean'}) generated={counts[-1][0]} "
              f"distinct={counts[-1][1]} {time.monotonic()-start:.2f}s", flush=True)
        stamp.write_text(digest)


if __name__ == "__main__":
    args = argparse.ArgumentParser()
    args.add_argument("--only", choices=sorted(CASES), action="append")
    args.add_argument("--force", action="store_true")
    args.add_argument("--refresh-traces", action="store_true",
                      help="Replace reachability fixtures instead of comparing them")
    opt = args.parse_args()
    if os.environ.get("TLC_WORKERS", "1") != "1" or os.environ.get("TLC_MUT_JOBS", "1") != "1":
        raise SystemExit("The read-only gate uses one worker and one job")
    if not JAR.is_file() or hashlib.sha256(JAR.read_bytes()).hexdigest() != SHA:
        raise SystemExit("Install the pinned tools with bash scripts/fetch_tools.sh")
    java = subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT)
    for case in opt.only or CASES:
        run(case, opt.force, opt.refresh_traces)
