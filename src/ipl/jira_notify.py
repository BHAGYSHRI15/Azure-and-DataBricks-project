"""Jira Cloud integration: payload builders, a small REST client and pipeline-failure reporting."""
from __future__ import annotations

import logging
import os
import traceback
from typing import Sequence

import requests

log = logging.getLogger(__name__)

FAILURE_LABEL = "ipl-pipeline"


def adf(text: str) -> dict:
    """Plain text -> Atlassian Document Format (required by the v3 API)."""
    paragraphs = [
        {"type": "paragraph", "content": [{"type": "text", "text": line}]}
        for line in text.split("\n")
        if line.strip()
    ]
    return {"type": "doc", "version": 1, "content": paragraphs or [{"type": "paragraph", "content": []}]}


def build_issue_payload(
    project_key: str,
    summary: str,
    description: str,
    issue_type: str = "Task",
    labels: Sequence[str] = (),
    parent_key: str | None = None,
) -> dict:
    fields: dict = {
        "project": {"key": project_key},
        "summary": summary[:250],
        "issuetype": {"name": issue_type},
        "description": adf(description),
        "labels": list(labels),
    }
    if parent_key:
        fields["parent"] = {"key": parent_key}
    return {"fields": fields}


class JiraClient:
    def __init__(self, base_url: str, email: str, api_token: str):
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        self.session.auth = (email, api_token)
        self.session.headers.update({"Accept": "application/json"})

    @classmethod
    def from_env(cls) -> "JiraClient | None":
        url, email, token = (os.getenv(k) for k in ("JIRA_BASE_URL", "JIRA_EMAIL", "JIRA_API_TOKEN"))
        return cls(url, email, token) if url and email and token else None

    def create_issue(self, payload: dict) -> str:
        r = self.session.post(f"{self.base_url}/rest/api/3/issue", json=payload, timeout=30)
        r.raise_for_status()
        return r.json()["key"]

    def add_comment(self, issue_key: str, text: str) -> None:
        r = self.session.post(
            f"{self.base_url}/rest/api/3/issue/{issue_key}/comment",
            json={"body": adf(text)},
            timeout=30,
        )
        r.raise_for_status()

    def find_open_issue(self, jql: str) -> str | None:
        r = self.session.post(
            f"{self.base_url}/rest/api/3/search/jql",
            json={"jql": jql, "fields": ["summary"], "maxResults": 1},
            timeout=30,
        )
        r.raise_for_status()
        issues = r.json().get("issues", [])
        return issues[0]["key"] if issues else None


def report_failure(stage: str | None, exc: BaseException, run_id: str) -> str | None:
    """Open (or comment on) one Jira bug per failing stage. Never raises - it must not mask the real error."""
    try:
        client = JiraClient.from_env()
        project = os.getenv("JIRA_PROJECT_KEY")
        if not client or not project:
            log.warning("Jira not configured; skipping failure ticket for stage %s", stage)
            return None

        stage = stage or "unknown"
        stage_label = f"{FAILURE_LABEL}-{stage}"
        trace = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-3000:]
        text = f"Run: {run_id}\nStage: {stage}\nError: {type(exc).__name__}: {exc}\n{trace}"

        existing = client.find_open_issue(
            f'project = "{project}" AND labels = "{stage_label}" AND statusCategory != Done'
        )
        if existing:
            client.add_comment(existing, text)
            return existing
        payload = build_issue_payload(
            project,
            f"[IPL pipeline] {stage} stage failed",
            text,
            issue_type="Bug",
            labels=[FAILURE_LABEL, stage_label],
        )
        return client.create_issue(payload)
    except Exception:  # noqa: BLE001
        log.exception("Could not report failure to Jira")
        return None
