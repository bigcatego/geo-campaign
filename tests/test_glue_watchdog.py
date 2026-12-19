from datetime import datetime, timedelta, timezone

from geo_campaign.glue_watchdog import find_runs_to_stop, run

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def job_run(run_id, state, hours_ago):
    return {"Id": run_id, "JobRunState": state, "StartedOn": NOW - timedelta(hours=hours_ago)}


class FakeGlue:
    def __init__(self, runs):
        self.runs = runs
        self.stopped = []

    def get_job_runs(self, JobName, MaxResults):  # noqa: N803
        return {"JobRuns": self.runs}

    def batch_stop_job_run(self, JobName, JobRunIds):  # noqa: N803
        self.stopped.extend(JobRunIds)


class FakeSns:
    def __init__(self):
        self.messages = []

    def publish(self, **kwargs):
        self.messages.append(kwargs)


def test_only_active_runs_over_the_limit_are_selected():
    runs = [
        job_run("old-running", "RUNNING", 5),
        job_run("new-running", "RUNNING", 1),
        job_run("old-stopped", "STOPPED", 9),
        job_run("old-failed", "FAILED", 9),
        job_run("old-starting", "STARTING", 6),
    ]
    got = {r["Id"] for r in find_runs_to_stop(runs, NOW, max_hours=4)}
    assert got == {"old-running", "old-starting"}


def test_run_exactly_at_the_limit_is_kept():
    assert find_runs_to_stop([job_run("r", "RUNNING", 4)], NOW, 4) == []


def test_stops_overdue_runs_and_alerts():
    glue, sns = FakeGlue([job_run("jr_1", "RUNNING", 5.5)]), FakeSns()
    result = run(glue, sns, job_name="j", topic_arn="arn:topic", max_hours=4, now=NOW)
    assert result == {"stopped": ["jr_1"]}
    assert glue.stopped == ["jr_1"]
    assert "jr_1" in sns.messages[0]["Message"] and "5.5 hours" in sns.messages[0]["Message"]


def test_does_nothing_when_nothing_is_overdue():
    glue, sns = FakeGlue([job_run("jr_1", "RUNNING", 1)]), FakeSns()
    assert run(glue, sns, job_name="j", topic_arn="t", max_hours=4, now=NOW) == {"stopped": []}
    assert glue.stopped == [] and sns.messages == []
