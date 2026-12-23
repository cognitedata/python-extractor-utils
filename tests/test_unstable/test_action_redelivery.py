"""
Tests for suppressing re-delivered actions until their outcome is acknowledged (EDG-966).

The Integrations API returns an action in every check-in response until it accepts an update moving it out of
``pending``. These tests check that such re-deliveries never run an action twice within one extractor process.

They do not need a CDF project: the Cognite client is a mock backed by a fake Integrations API.
"""

import logging
import threading
from collections.abc import Callable
from typing import Any, Literal
from unittest.mock import MagicMock, patch

import pytest
import requests
from cognite.client.exceptions import CogniteAPIError

from cognite.extractorutils.threading import CancellationToken
from cognite.extractorutils.unstable.core._dto import ActionStatus, ActionUpdate
from cognite.extractorutils.unstable.core.actions import ActionContext, CustomAction
from cognite.extractorutils.unstable.core.base import FullConfig
from cognite.extractorutils.unstable.core.checkin_worker import MAX_ACTION_UPDATES_PER_CHECKIN, CheckinWorker
from cognite.extractorutils.unstable.core.tasks import ScheduledTask, TaskContext

from .conftest import TestConfig, TestExtractor

_INTEGRATION = "test-integration"
_TERMINAL = {ActionStatus.succeeded, ActionStatus.failed, ActionStatus.canceled}


class _FakeIntegrationsApi:
    """
    Mirrors how the Integrations API tracks actions on check-in.

    Updates are applied first, except to actions already in a terminal state, then every action still ``pending``
    or ``cancel_pending`` is returned. ``fail_next`` makes the next check-in fail: ``rejected`` before the updates
    are applied, ``lost`` after (the response never reaches the extractor).
    """

    def __init__(self) -> None:
        self.statuses: dict[str, ActionStatus] = {}
        self.fail_next: Literal["rejected", "lost"] | None = None

    def trigger(self, external_id: str) -> None:
        self.statuses[external_id] = ActionStatus.pending

    def post(self, url: str, json: dict[str, Any], headers: dict[str, str]) -> MagicMock:
        failure, self.fail_next = self.fail_next, None
        if failure == "rejected":
            raise CogniteAPIError("Internal server error", code=500)

        for update in json.get("actionUpdates", []):
            if self.statuses.get(update["externalId"]) not in _TERMINAL:
                self.statuses[update["externalId"]] = ActionStatus(update["status"])

        if failure == "lost":
            raise requests.exceptions.ReadTimeout("read timed out")

        pending = [
            {"externalId": external_id, "actionName": "work", "status": status.value}
            for external_id, status in self.statuses.items()
            if status in (ActionStatus.pending, ActionStatus.cancel_pending)
        ]
        response = MagicMock()
        response.json.return_value = {"externalId": _INTEGRATION, "pendingActions": pending or None}
        return response


def _make_worker(api: _FakeIntegrationsApi | None = None) -> CheckinWorker:
    client = MagicMock()
    client.config.project = "test-project"
    client.post.side_effect = (api or _FakeIntegrationsApi()).post
    worker = CheckinWorker(client, _INTEGRATION, logging.getLogger("test.action_redelivery"))
    worker._has_reported_startup = True
    return worker


def _record_dispatches(worker: CheckinWorker) -> list[list[str]]:
    dispatched: list[list[str]] = []
    worker.set_action_dispatcher(lambda actions: dispatched.append([a.external_id for a in actions]))
    return dispatched


def _deliver(
    worker: CheckinWorker,
    external_id: str,
    status: ActionStatus = ActionStatus.pending,
    action_name: str = "work",
) -> None:
    worker._handle_checkin_response(
        {
            "externalId": _INTEGRATION,
            "pendingActions": [{"externalId": external_id, "actionName": action_name, "status": status.value}],
        }
    )
    _join_threads("ActionDispatcher")


def _flush(worker: CheckinWorker) -> None:
    worker.flush(CancellationToken())
    _join_threads("ActionDispatcher")


def _join_threads(name: str) -> None:
    for thread in threading.enumerate():
        if thread.name == name:
            thread.join(timeout=5)


def test_redelivery_while_running_is_not_dispatched_again() -> None:
    api = _FakeIntegrationsApi()
    worker = _make_worker(api)
    dispatched = _record_dispatches(worker)

    api.trigger("act-1")
    _flush(worker)
    # act-1 is still pending on the server (no update sent yet), so it is returned again alongside act-2.
    api.trigger("act-2")
    _flush(worker)

    assert dispatched == [["act-1"], ["act-2"]]


def test_outcome_held_back_by_batching_suppresses_redelivery_until_acknowledged() -> None:
    api = _FakeIntegrationsApi()
    worker = _make_worker(api)
    dispatched = _record_dispatches(worker)

    api.trigger("act-1")
    _flush(worker)
    # Older updates fill the next check-in, so act-1's outcome only goes out in the one after.
    for i in range(MAX_ACTION_UPDATES_PER_CHECKIN):
        worker.queue_action_update(ActionUpdate(external_id=f"other-{i}", status=ActionStatus.running))
    worker.queue_action_update(ActionUpdate(external_id="act-1", status=ActionStatus.succeeded))

    _flush(worker)
    assert api.statuses["act-1"] == ActionStatus.pending, "act-1 must have been re-delivered by this check-in"
    _flush(worker)

    assert dispatched == [["act-1"]]
    assert api.statuses["act-1"] == ActionStatus.succeeded
    assert worker._tracked_actions == {}, "an acknowledged outcome must release its action"


@pytest.mark.parametrize("failure", ["rejected", "lost"])
def test_failed_checkin_keeps_outcome_and_suppression_until_acknowledged(
    failure: Literal["rejected", "lost"],
) -> None:
    api = _FakeIntegrationsApi()
    worker = _make_worker(api)
    dispatched = _record_dispatches(worker)
    api.trigger("act-1")
    _flush(worker)
    outcome = ActionUpdate(external_id="act-1", status=ActionStatus.succeeded, result_message="done")
    worker.queue_action_update(outcome)

    api.fail_next = failure
    _flush(worker)
    _deliver(worker, "act-1")

    assert dispatched == [["act-1"]]
    assert worker._action_updates == [outcome], "the outcome must be requeued for the next check-in"

    _flush(worker)

    assert api.statuses["act-1"] == ActionStatus.succeeded
    assert worker._tracked_actions == {}


@pytest.mark.parametrize(
    "state,expect_dispatched",
    [
        pytest.param("running", True, id="running-is-canceled"),
        pytest.param("finished", False, id="finished-reports-its-outcome"),
        pytest.param("unknown", True, id="unknown-is-confirmed"),
    ],
)
def test_cancel_pending_is_forwarded_unless_action_finished(state: str, expect_dispatched: bool) -> None:
    worker = _make_worker()
    dispatched = _record_dispatches(worker)
    if state != "unknown":
        _deliver(worker, "act-1")
    if state == "finished":
        worker.queue_action_update(ActionUpdate(external_id="act-1", status=ActionStatus.succeeded))
    dispatched.clear()

    _deliver(worker, "act-1", ActionStatus.cancel_pending)

    assert dispatched == ([["act-1"]] if expect_dispatched else [])


def _blocking_custom_action(extractor: TestExtractor, target: Callable[[], None]) -> str:
    def run(ctx: ActionContext) -> None:
        target()

    extractor.add_action(CustomAction(name="work", target=run))
    return "work"


def _blocking_task(extractor: TestExtractor, target: Callable[[], None]) -> str:
    def run(ctx: TaskContext) -> None:
        target()

    extractor.add_task(ScheduledTask.from_interval(interval="1h", name="sync", target=run))
    return "Start sync"


@pytest.mark.parametrize(
    "register", [pytest.param(_blocking_custom_action, id="custom"), pytest.param(_blocking_task, id="start_task")]
)
def test_extractor_runs_redelivered_action_once(register: Callable[[TestExtractor, Callable[[], None]], str]) -> None:
    worker = _make_worker()
    conn = MagicMock()
    conn.integration.external_id = _INTEGRATION
    extractor = TestExtractor(
        FullConfig(
            connection_config=conn,
            application_config=TestConfig(parameter_one=1, parameter_two="a"),
            current_config_revision=1,
        ),
        worker,
    )
    worker.set_action_dispatcher(extractor._handle_actions)
    started = threading.Event()
    release = threading.Event()
    invocations: list[str] = []

    def target() -> None:
        invocations.append("run")
        started.set()
        release.wait(timeout=5)

    action_name = register(extractor, target)

    _deliver(worker, "act-1", action_name=action_name)
    assert started.wait(timeout=5)
    _deliver(worker, "act-1", action_name=action_name)  # while running
    release.set()
    _join_threads("Action-act-1")
    _deliver(worker, "act-1", action_name=action_name)  # finished, outcome not yet acknowledged

    assert invocations == ["run"]
    assert [u.status for u in worker._action_updates] == [ActionStatus.running, ActionStatus.succeeded]

    _flush(worker)

    assert worker._tracked_actions == {}


def test_acknowledging_an_older_outcome_does_not_release_a_newer_one() -> None:
    worker = _make_worker()
    older = ActionUpdate(external_id="act-1", status=ActionStatus.failed)
    newer = ActionUpdate(external_id="act-1", status=ActionStatus.succeeded)
    worker.queue_action_update(older)
    worker.queue_action_update(newer)

    # An equal-but-not-identical update (e.g. a deserialized copy) must not release it either.
    worker._release_acknowledged_actions([older, newer.model_copy()])

    assert worker._tracked_actions == {"act-1": newer}

    worker._release_acknowledged_actions([newer])

    assert worker._tracked_actions == {}


def test_dispatcher_thread_start_failure_releases_claims_so_redelivery_retries() -> None:
    worker = _make_worker()
    dispatched = _record_dispatches(worker)
    # act-2 is running; its cancel_pending delivery was never claimed and must not release the running claim.
    _deliver(worker, "act-2")
    dispatched.clear()

    with patch("cognite.extractorutils.unstable.core.checkin_worker.Thread") as thread_cls:
        thread_cls.return_value.start.side_effect = RuntimeError("can't start new thread")
        worker._handle_checkin_response(
            {
                "externalId": _INTEGRATION,
                "pendingActions": [
                    {"externalId": "act-1", "actionName": "work", "status": "pending"},
                    {"externalId": "act-2", "actionName": "work", "status": "cancel_pending"},
                ],
            }
        )

    assert worker._tracked_actions == {"act-2": None}

    _deliver(worker, "act-1")

    assert dispatched == [["act-1"]]
