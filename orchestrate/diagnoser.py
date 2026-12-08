"""In-process diagnosis: reads the failed nodes of a workflow and classifies why it failed
(see ``diagnosis.classify``). No separate plugin is involved."""
from __future__ import annotations


class InlineDiagnoser:
    """Diagnoses a failed workflow with the same CUBE client the orchestrator already has."""

    def __init__(self, client):
        self._client = client

    def diagnose(self, workflow_id: int):
        from .diagnosis import classify
        return classify(self._client.get_failed_instances(workflow_id))
