from ipl import jira_notify, jira_seed
from ipl.teams import canonical_team


def test_canonical_team():
    assert canonical_team("Delhi Daredevils") == "Delhi Capitals"
    assert canonical_team("  Kings XI   Punjab ") == "Punjab Kings"
    assert canonical_team("Mumbai Indians") == "Mumbai Indians"
    assert canonical_team(None) is None


def test_issue_payload_with_parent_and_adf():
    p = jira_notify.build_issue_payload("IPL", "x" * 300, "line1\n\nline2", "Story", ["a"], parent_key="IPL-1")
    f = p["fields"]
    assert len(f["summary"]) == 250
    assert f["parent"] == {"key": "IPL-1"}
    assert f["issuetype"] == {"name": "Story"}
    assert [c["content"][0]["text"] for c in f["description"]["content"]] == ["line1", "line2"]


def test_backlog_plan_shape():
    plan = jira_seed.build_plan("IPL")
    assert len(plan) == len(jira_seed.BACKLOG)
    assert all(b["epic"]["fields"]["issuetype"]["name"] == "Epic" for b in plan)
    assert all(s["fields"]["issuetype"]["name"] == "Story" for b in plan for s in b["stories"])


class FakeClient:
    def __init__(self, existing=None):
        self.existing, self.created, self.comments = existing, [], []

    def find_open_issue(self, jql):
        self.jql = jql
        return self.existing

    def create_issue(self, payload):
        self.created.append(payload)
        return "IPL-99"

    def add_comment(self, key, text):
        self.comments.append((key, text))


def test_apply_plan_links_stories_to_epics():
    class Seq(FakeClient):
        n = 0

        def create_issue(self, payload):
            Seq.n += 1
            self.created.append(payload)
            return f"IPL-{Seq.n}"

    client = Seq()
    created = jira_seed.apply_plan(client, jira_seed.build_plan("IPL"))
    first_epic = next(iter(created))
    child = client.created[1]
    assert child["fields"]["parent"] == {"key": first_epic}


def test_report_failure_creates_then_comments(monkeypatch):
    monkeypatch.setenv("JIRA_PROJECT_KEY", "IPL")
    fake = FakeClient()
    monkeypatch.setattr(jira_notify.JiraClient, "from_env", classmethod(lambda cls: fake))
    assert jira_notify.report_failure("silver", ValueError("boom"), "run1") == "IPL-99"
    assert fake.created[0]["fields"]["issuetype"] == {"name": "Bug"}
    assert "ipl-pipeline-silver" in fake.created[0]["fields"]["labels"]

    fake2 = FakeClient(existing="IPL-5")
    monkeypatch.setattr(jira_notify.JiraClient, "from_env", classmethod(lambda cls: fake2))
    assert jira_notify.report_failure("silver", ValueError("boom"), "run2") == "IPL-5"
    assert fake2.comments and not fake2.created


def test_report_failure_without_config_is_noop(monkeypatch):
    for k in ("JIRA_BASE_URL", "JIRA_EMAIL", "JIRA_API_TOKEN", "JIRA_PROJECT_KEY"):
        monkeypatch.delenv(k, raising=False)
    assert jira_notify.report_failure("gold", RuntimeError("x"), "r") is None
