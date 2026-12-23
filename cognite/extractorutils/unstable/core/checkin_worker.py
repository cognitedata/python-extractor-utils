"""
Check-in worker for reporting errors and task updates to the CDF Integrations API.

The logic in this file is based off of the implementation in the dotnet extractorutils package.

It manages the reporting of startup, errors, and task updates to the Integrations API.

It ensures that startup (on none extractor related errors) are reported first,
followed by (all) errors and task updates.
"""

import sys
from collections.abc import Callable
from http import HTTPStatus
from logging import Logger
from secrets import SystemRandom
from threading import RLock, Thread
from time import sleep

import httpx
import requests
from cognite.client import CogniteClient
from cognite.client.exceptions import CogniteAPIError, CogniteAuthError, CogniteConnectionError
from oauthlib.oauth2 import ServerError, TemporarilyUnavailableError  # type: ignore[import-untyped]
from requests import Response

from cognite.extractorutils.threading import CancellationToken
from cognite.extractorutils.unstable.configuration.models import ConfigRevision
from cognite.extractorutils.unstable.core._dto import (
    Action,
    ActionStatus,
    ActionUpdate,
    CheckinRequest,
    CheckinResponse,
    JSONType,
    MessageType,
    StartupRequest,
    TaskUpdate,
)
from cognite.extractorutils.unstable.core._dto import (
    Error as DtoError,
)
from cognite.extractorutils.unstable.core.errors import Error
from cognite.extractorutils.util import now

DEFAULT_SLEEP_INTERVAL = STARTUP_BACKOFF_SECONDS = 30.0
MAX_ERRORS_PER_CHECKIN = MAX_TASK_UPDATES_PER_CHECKIN = 1000
MAX_ACTION_UPDATES_PER_CHECKIN = 100
rng = SystemRandom()

# Once one of these is accepted, the Integrations API stops returning the action and ignores further updates for it.
_TERMINAL_ACTION_STATUSES = frozenset({ActionStatus.succeeded, ActionStatus.failed, ActionStatus.canceled})

# Errors that mean "could not reach CDF right now" rather than "the request or credentials are wrong". The Cognite SDK
# only wraps some of these (e.g. connection errors from API calls, OAuth2Error from token refresh), so raw
# requests/httpx transport errors and timeouts (notably from the OAuth token refresh) can still surface unwrapped.
# Deliberately narrow: configuration mistakes (invalid URL, missing schema, unsupported protocol) must stay fatal.
_TRANSIENT_ERRORS: tuple[type[BaseException], ...] = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    httpx.TimeoutException,
    httpx.NetworkError,
    TimeoutError,
    ConnectionError,
)

# The identity provider reporting a problem on its side rather than with the credentials. The SDK wraps these in a
# CogniteAuthError, with the oauthlib error as the cause.
_TRANSIENT_TOKEN_ERRORS: tuple[type[BaseException], ...] = (ServerError, TemporarilyUnavailableError)


def _safe_dispatch(
    dispatcher: Callable[[list[Action]], None],
    actions: list[Action],
    logger: Logger,
) -> None:
    try:
        dispatcher(actions)
    except Exception:
        logger.exception("Unhandled exception in action dispatcher")


class CheckinWorker:
    """
    A worker to manage how we report check-ins to the Integrations API.

    This will help us:
    1. Ensure that we don't report any check-ins before the start up is reported.
    1. Manage how we batch errors and task updates.
    2. Manage how we handle retries and backoff.
    """

    def __init__(
        self,
        cognite_client: CogniteClient,
        integration: str,
        logger: Logger,
    ) -> None:
        """
        Initialize the CheckinWorker.

        Arguments:
            cognite_client (CogniteClient): Cognite client to use for API requests.
            integration (str): The external ID of the integration.
            logger (Logger): Logger to use for logging.
            on_revision_change (Callable[[int], None]): A trigger function to call when
                                                        the configuration revision changes.
            on_fatal_error: Callable[[Exception], None]: A trigger function to call when a fatal error occurs
                                                         such as a wrong CDF credentials.
            active_revision (ConfigRevision): The initial config revision when the worker is initialized.
            retry_startup (bool): Whether to retry reporting startup if it fails. Defaults to False.
        """
        self._cognite_client: CogniteClient = cognite_client
        self._integration: str = integration
        self._logger: Logger = logger
        self._on_revision_change: Callable[[int], None] | None = None
        self._on_fatal_error: Callable[[Exception], None] | None = None
        self._is_running: bool = False
        self._retry_startup: bool = False
        self._has_reported_startup: bool = False
        self._active_revision: ConfigRevision = "local"
        self._errors: dict[str, Error] = {}
        self._task_updates: list[TaskUpdate] = []
        self._action_updates: list[ActionUpdate] = []
        # The Integrations API returns an action in every response until it accepts an update moving it out of
        # `pending`, so an action can be re-delivered while it runs, or after it finished but before its terminal
        # update was accepted (held back by batching or a failed check-in). Keyed by Action.external_id: None while
        # the action runs, its terminal update once it finished. An entry is released when that update is
        # acknowledged, and re-deliveries until then are not dispatched again.
        self._tracked_actions: dict[str, ActionUpdate | None] = {}
        self._action_dispatcher: Callable[[list[Action]], None] | None = None
        self._lock = RLock()
        self._flush_lock = RLock()

    def __getstate__(self) -> dict[str, object]:
        """
        Return the worker's state for pickling, dropping the locks.

        The worker is passed to ``multiprocessing.Process`` as a target argument, which pickles it
        when the process is started with the ``spawn`` method (the default on macOS and Windows).
        ``threading.RLock`` cannot be pickled, and a lock inherited from the parent process would be
        meaningless in the child anyway, so the locks are recreated fresh in ``__setstate__`` instead.
        """
        state = self.__dict__.copy()
        del state["_lock"]
        del state["_flush_lock"]
        return state

    def __setstate__(self, state: dict[str, object]) -> None:
        """
        Restore the worker's state after unpickling, recreating the locks dropped by ``__getstate__``.
        """
        self.__dict__.update(state)
        self._lock = RLock()
        self._flush_lock = RLock()

    @property
    def active_revision(self) -> ConfigRevision:
        """Get the active configuration revision."""
        return self._active_revision

    @active_revision.setter
    def active_revision(self, value: ConfigRevision) -> None:
        with self._lock:
            self._active_revision = value

    def reset_startup(self) -> None:
        """
        Reset startup.

        This will reset startup if and when the extractor restarts either
        due to changes in the config or the extractor just starting for the first time.

        """
        with self._lock:
            self._is_running = False
            self._has_reported_startup = False

    def set_action_dispatcher(self, dispatcher: Callable[[list[Action]], None]) -> None:
        """
        Register the callback invoked on a daemon thread when the server returns pending_actions.

        Re-deliveries of actions that are still running, or whose terminal update has not been acknowledged yet, are
        not passed to the dispatcher. Every action it receives that is not ``cancel_pending`` must eventually get a
        terminal update through ``queue_action_update``: until then, re-deliveries of it are dropped.
        """
        # No lock: GIL makes a single reference store atomic; _handle_checkin_response snapshots it locally.
        self._action_dispatcher = dispatcher

    def queue_action_update(self, update: ActionUpdate) -> None:
        """
        Queue an action update to be included in the next checkin request.

        This method is thread-safe and may be called from action handler threads.

        Arguments:
            update (ActionUpdate): The action update to queue.
        """
        with self._lock:
            self._action_updates.append(update)
            if update.status in _TERMINAL_ACTION_STATUSES:
                self._tracked_actions[update.external_id] = update

    def set_on_revision_change_handler(self, on_revision_change: Callable[[int], None]) -> None:
        """
        Set the handler for when the configuration revision changes.

        This handler will be called with the new configuration revision when it changes.

        Arguments:
            on_revision_change (Callable[[int], None]): A callback to call when the configuration revision.
        """
        self._on_revision_change = on_revision_change

    def set_on_fatal_error_handler(self, on_fatal_error: Callable[[Exception], None]) -> None:
        """
        Set the handler for when a fatal error occurs.

        This handler will be called with the exception when a fatal error occurs, such as a wrong CDF credentials.

        Arguments:
            on_fatal_error (Callable[[Exception], None]): A callback to call when a fatal error occurs.
        """
        self._on_fatal_error = on_fatal_error

    def notify_fatal_error(self, error: Exception) -> None:
        """
        Invoke the fatal error handler (if any) with the given error.

        Used by callers that fail outside of a check-in request, such as when building the startup request.

        Arguments:
            error (Exception): The error that should be treated as fatal.
        """
        if self._on_fatal_error is not None:
            self._on_fatal_error(error)

    def set_retry_startup(self, retry_startup: bool) -> None:
        """
        Set whether to retry reporting startup if it fails.

        Arguments:
            retry_startup (bool): Whether to retry reporting startup if it fails.
        """
        self._retry_startup = retry_startup

    def run_periodic_checkin(
        self, cancellation_token: CancellationToken, startup_request: StartupRequest, interval: float | None = None
    ) -> None:
        """
        Run periodic check ins with the Integrations API.

        This method will start a process that periodically reports check-ins to the Integrations API.
        It will also ensure that we report the start up first or just report errors that are not associated with a task

        Arguments:
            cancellation_token: A token to cancel the periodic check-in.
            startup_request: The start up request.
            interval: The interval in seconds between each check-in. If None, defaults to DEFAULT_SLEEP_INTERVAL.
        """
        with self._lock:
            if self._is_running:
                raise RuntimeError("Attempting to start a check-in worker that was already running")
            self._is_running = True

        self._run_startup_report(cancellation_token, startup_request, interval)

        report_interval = interval or DEFAULT_SLEEP_INTERVAL

        while not cancellation_token.is_cancelled:
            self._logger.debug("Running periodic check-in with interval %.2f seconds", report_interval)
            self.flush(cancellation_token)
            self._logger.debug(f"Check-in worker finished check-in, sleeping for {report_interval:.2f} seconds")
            cancellation_token.wait(report_interval)

    def _run_startup_report(
        self, cancellation_token: CancellationToken, startup_request: StartupRequest, interval: float | None = None
    ) -> None:
        with self._flush_lock:
            while not cancellation_token.is_cancelled:
                should_retry = self._report_startup(startup_request)
                if not should_retry:
                    self._has_reported_startup = True
                    break
                elif not self._retry_startup:
                    raise RuntimeError("Could not report startup")

                interval = interval or STARTUP_BACKOFF_SECONDS
                next_retry = interval / 2 + interval * rng.random()
                self._logger.info("Failed to report startup, retrying in %.2f seconds", next_retry)
                sleep(next_retry)

    def _report_startup(self, startup_request: StartupRequest) -> bool:
        return self._wrap_checkin_like_request(
            lambda: self._cognite_client.post(
                f"/api/v1/projects/{self._cognite_client.config.project}/integrations/startup",
                json=startup_request.model_dump(mode="json", by_alias=True),
                headers={"cdf-version": "alpha"},
            )
        )

    def _handle_checkin_response(self, response: JSONType) -> None:
        checkin_response = CheckinResponse.model_validate(response)
        self._logger.debug("Received check-in response: %s", checkin_response)

        if checkin_response.last_config_revision is not None:
            if self._active_revision == "local":
                self._logger.warning(
                    "Remote config revision changed "
                    f"{self._active_revision} -> {checkin_response.last_config_revision}. "
                    "The extractor is currently using local configuration and will need to be manually restarted "
                    "and configured to use remote config for the new config to take effect.",
                )
            elif self._active_revision < checkin_response.last_config_revision:
                if self._on_revision_change is not None:
                    self._logger.info(
                        "Remote config revision changed %s -> %s. The extractor will now use the new configuration.",
                        self._active_revision,
                        checkin_response.last_config_revision,
                    )
                    self._on_revision_change(checkin_response.last_config_revision)
                self._active_revision = checkin_response.last_config_revision

        dispatcher = self._action_dispatcher
        if checkin_response.pending_actions and dispatcher is not None:
            # Claiming here, on the check-in thread, rather than in the dispatcher thread orders every claim before
            # the acknowledgement of any later check-in, so a dispatch that starts late can never claim an action
            # that was just released. It also makes overlapping dispatches safe.
            actions = self._claim_actions(checkin_response.pending_actions)
            if actions:
                try:
                    Thread(
                        target=_safe_dispatch,
                        args=(dispatcher, actions, self._logger),
                        name="ActionDispatcher",
                        daemon=True,
                    ).start()
                except Exception:
                    # Nothing was dispatched, so release the claims: the next re-delivery gets a chance to run them.
                    self._logger.exception("Failed to start the action dispatcher thread")
                    self._release_unstarted_actions(actions)

    def _claim_actions(self, actions: list[Action]) -> list[Action]:
        """
        Claim the delivered actions that should be dispatched, dropping re-deliveries of tracked ones.

        A ``cancel_pending`` delivery is not an execution request: it is forwarded unless the action already finished,
        so the dispatcher can cancel the running invocation, or confirm the cancellation of one it never ran. A
        finished action's queued outcome is reported instead, which the Integrations API accepts in place of
        ``canceled``.

        Claims are kept if the dispatcher fails, since an action that may have started must not run again. One that
        never started stays pending until it is canceled, which is forwarded and confirmed.
        """
        to_dispatch: list[Action] = []
        with self._lock:
            for action in actions:
                is_tracked = action.external_id in self._tracked_actions
                outcome = self._tracked_actions.get(action.external_id)
                if action.status == ActionStatus.cancel_pending:
                    should_dispatch = outcome is None
                else:
                    should_dispatch = not is_tracked
                    if should_dispatch:
                        self._tracked_actions[action.external_id] = None

                if should_dispatch:
                    to_dispatch.append(action)
                else:
                    self._logger.debug(
                        "Ignoring re-delivered action '%s' (%s): %s.",
                        action.external_id,
                        action.status.value,
                        "it is still running"
                        if outcome is None
                        else f"its outcome '{outcome.status.value}' is awaiting acknowledgement",
                    )
        return to_dispatch

    def _release_unstarted_actions(self, actions: list[Action]) -> None:
        with self._lock:
            for action in actions:
                # cancel_pending deliveries were never claimed: their entry, if any, belongs to the action's own run.
                if (
                    action.status != ActionStatus.cancel_pending
                    and self._tracked_actions.get(action.external_id) is None
                ):
                    self._tracked_actions.pop(action.external_id, None)

    def _release_acknowledged_actions(self, action_updates: list[ActionUpdate]) -> None:
        with self._lock:
            for update in action_updates:
                # Identity check: a newer outcome recorded for the same action must stay until it is acknowledged too.
                if self._tracked_actions.get(update.external_id) is update:
                    del self._tracked_actions[update.external_id]

    def flush(self, cancellation_token: CancellationToken) -> None:
        """
        Flush available check-ins.

        Arguments:
        cancellation_token: A token to cancel the check-in reporting.
        """
        with self._flush_lock:
            self._logger.debug(
                "Going to report check-in with %d errors, %d task updates and %d action updates.",
                len(self._errors),
                len(self._task_updates),
                len(self._action_updates),
            )
            self.report_checkin(cancellation_token)

    def report_checkin(self, cancellation_token: CancellationToken) -> None:
        """
        Report a check-in to the Integrations API.

        Arguments:
        cancellation_token: A token to cancel the check-in reporting.
        """
        with self._lock:
            if not self._has_reported_startup:
                new_errors = [error for error in self._errors.values() if error._task_name is None]
                if len(new_errors) == 0:
                    self._logger.info("No startup request has been reported yet, skipping check-in.")
                    return

                self._logger.warning(
                    "Check-in worker has not reported startup yet, only reporting errors not associated with a task."
                )
                for error in new_errors:
                    del self._errors[error.external_id]
                task_updates: list[TaskUpdate] = []
                # action_updates are not suppressed here: outcome reports should reach
                # the server as soon as possible regardless of startup state.
            else:
                new_errors = list(self._errors.values())
                self._errors.clear()
                task_updates = self._task_updates[:]
                self._task_updates.clear()

            new_errors.sort(key=lambda e: e.end_time or e.start_time)
            task_updates.sort(key=lambda t: t.timestamp)

        while not cancellation_token.is_cancelled:
            if len(new_errors) <= MAX_ERRORS_PER_CHECKIN and len(task_updates) <= MAX_TASK_UPDATES_PER_CHECKIN:
                self._logger.debug("Writing %d errors and %d task updates.", len(new_errors), len(task_updates))
                errors_to_write = new_errors
                new_errors = []
                task_updates_to_write = task_updates
                task_updates = []
                self.try_write_checkin(
                    errors_to_write,
                    task_updates_to_write,
                )
                break

            errs_idx = 0
            tasks_idx = 0

            while (
                (errs_idx < len(new_errors) or tasks_idx < len(task_updates))
                and errs_idx < MAX_ERRORS_PER_CHECKIN
                and tasks_idx < MAX_TASK_UPDATES_PER_CHECKIN
            ):
                err = new_errors[errs_idx] if errs_idx < len(new_errors) else None
                err_time = sys.maxsize if err is None else (err.end_time or err.start_time)
                task_time = task_updates[tasks_idx].timestamp if tasks_idx < len(task_updates) else sys.maxsize

                if err_time <= task_time:
                    errs_idx += 1
                if task_time <= err_time:
                    tasks_idx += 1
            self._logger.debug(f"Batching check-in with {errs_idx} errors and {tasks_idx} task updates.")

            errors_to_write = new_errors[:errs_idx]
            task_updates_to_write = task_updates[:tasks_idx]

            self._logger.debug("Writing check-in with batching needed.")
            self._logger.debug(
                "Writing %d errors and %d task updates.", len(errors_to_write), len(task_updates_to_write)
            )

            if errs_idx > 0:
                new_errors = new_errors[errs_idx:]
            if tasks_idx > 0:
                task_updates = task_updates[tasks_idx:]
            self.try_write_checkin(
                errors_to_write,
                task_updates_to_write,
            )
            if errs_idx == 0 and tasks_idx == 0:
                self._logger.debug("Check-in worker finished writing check-in.")
                break

        if cancellation_token.is_cancelled:
            self._logger.debug("Extractor was stopped during check-in, requeuing remaining errors and task updates.")
            self._requeue_checkin(new_errors, task_updates)

    def try_write_checkin(self, errors: list[Error], task_updates: list[TaskUpdate]) -> None:
        """
        We try to write a check-in.

        This will try to write a check in to integrations.

        Arguments:
        errors(list[Error]): The errors to write.
        task_updates(list[TaskUpdate]): The task updates to write.
        """
        with self._lock:
            if len(self._action_updates) > MAX_ACTION_UPDATES_PER_CHECKIN:
                action_updates = self._action_updates[:MAX_ACTION_UPDATES_PER_CHECKIN]
                self._action_updates = self._action_updates[MAX_ACTION_UPDATES_PER_CHECKIN:]
            else:
                action_updates = self._action_updates
                self._action_updates = []

        checkin_request = CheckinRequest(
            external_id=self._integration,
            errors=list(map(DtoError.from_internal, errors)) if len(errors) > 0 else None,
            task_events=task_updates if len(task_updates) > 0 else None,
            action_updates=action_updates or None,
        )
        should_requeue = self._wrap_checkin_like_request(
            lambda: self._cognite_client.post(
                f"/api/v1/projects/{self._cognite_client.config.project}/integrations/checkin",
                json=checkin_request.model_dump(mode="json", by_alias=True),
                headers={"cdf-version": "alpha"},
            )
        )

        if should_requeue:
            self._requeue_checkin(errors, checkin_request.task_events, action_updates)
        else:
            self._release_acknowledged_actions(action_updates)

    def report_error(self, error: Error) -> None:
        """
        Queue check-in error to be reported to Integrations API.

        This method is used to report errors that occur during the execution of the extractor.
        It will automatically requeue the error if the check-in fails.
        """
        with self._lock:
            if error.external_id not in self._errors:
                self._errors[error.external_id] = error
            else:
                self._logger.warning(f"Error {error.external_id} already reported, skipping re-reporting.")

    def try_report_error(self, error: Error) -> None:
        """
        This method will try to queue an error to be reported to the Integrations API.

        Arguments:
            error (Error): The error to report.
        """
        with self._lock:
            if error.external_id not in self._errors:
                self._errors[error.external_id] = error

    def report_task_start(self, name: str, message: MessageType | None = None, timestamp: int | None = None) -> None:
        """
        Queue task start to be reported to Integrations API.

        This method is used to queue start related to tasks that are running in the extractor.
        It will automatically requeue the task update if the check-in fails.
        """
        with self._lock:
            self._task_updates.append(
                TaskUpdate(type="started", name=name, timestamp=timestamp or (int(now() * 1000)), message=message)
            )

    def report_task_end(self, name: str, message: MessageType | None = None, timestamp: int | None = None) -> None:
        """
        Queue task start to be reported to Integrations API.

        This method is used to queue end related to tasks that are running in the extractor.
        It will automatically requeue the task update if the check-in fails.
        """
        with self._lock:
            self._task_updates.append(
                TaskUpdate(type="ended", name=name, timestamp=timestamp or (int(now() * 1000)), message=message)
            )

    def _requeue_checkin(
        self,
        errors: list[Error] | None,
        task_updates: list[TaskUpdate] | None,
        action_updates: list[ActionUpdate] | None = None,
    ) -> None:
        with self._lock:
            for error in errors or []:
                if error.external_id not in self._errors:
                    self._errors[error.external_id] = error
            self._task_updates.extend(task_updates or [])
            if action_updates:
                self._action_updates = action_updates + self._action_updates

    def _wrap_checkin_like_request(self, request: Callable[[], Response]) -> bool:
        """
        Run a check-in like request and classify any failure.

        Transient network problems are logged and requeued without being fatal. Only authentication/authorization
        failures (401/403, bad credentials) and unexpected errors are reported as fatal.

        Returns:
            True if the payload of the request should be requeued.
        """
        try:
            self._handle_checkin_response(request().json())
            return False
        except Exception as e:
            fatal_error = self._classify_checkin_error(e)
            if fatal_error is not None:
                self.notify_fatal_error(fatal_error)
            return True

    def _classify_checkin_error(self, e: Exception) -> Exception | None:
        """
        Log a failed check-in like request and decide whether it is fatal.

        Returns:
            The exception to report as fatal, or None if the failure is not fatal and should just be retried.
        """
        if isinstance(e, CogniteConnectionError):
            if e.__cause__ is not None:
                self._logger.error(str(e.__cause__))
            self._logger.critical("Could not connect to CDF. Please check your configuration.")
            return None

        if isinstance(e, CogniteAuthError):
            self._logger.error(str(e))
            if isinstance(e.__cause__, _TRANSIENT_ERRORS + _TRANSIENT_TOKEN_ERRORS):
                # The token endpoint could not be reached; this says nothing about the credentials.
                self._log_transient_error("Could not reach the token endpoint to get an access token", e.__cause__)
                return None
            self._logger.critical("Could not get an access token. Please check your configuration.")
            return e

        if isinstance(e, CogniteAPIError):
            if e.code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
                status = HTTPStatus(e.code)
                self._logger.critical(
                    f"Got a {status.value} ({status.phrase}) error from CDF. Please check your configuration. "
                    "Make sure the credentials and project are correct."
                )
                return e
            self._logger.critical(str(e.message) if e.message else f"Error while connecting to CDF {e!s}")
            return None

        if isinstance(e, _TRANSIENT_ERRORS):
            self._log_transient_error("Could not reach CDF", e)
            return None

        self._logger.critical(f"Extractor could not connect to CDF {e!s}")
        return e

    def _log_transient_error(self, message: str, error: BaseException) -> None:
        self._logger.warning(
            "%s (%s: %s). The check-in will be retried at the next check-in.", message, type(error).__name__, error
        )
