"""Policy-first model and tool gateway controls."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from sda.artifacts.fingerprint import fingerprint


class GatewayDenied(PermissionError):
    """Raised when a model/tool interaction is outside policy."""


@dataclass(frozen=True, slots=True)
class GatewayPolicy:
    allowed_models: tuple[str, ...]
    allowed_tools: tuple[str, ...]
    max_requests_per_run: int = 100
    max_estimated_cost: float = 0.0

    def __post_init__(self) -> None:
        if not self.allowed_models:
            raise ValueError("gateway requires at least one allowed model")
        if self.max_requests_per_run < 1 or self.max_estimated_cost < 0:
            raise ValueError("gateway limits are invalid")


class GatewayBudget:
    def __init__(self, policy: GatewayPolicy) -> None:
        self.policy = policy
        self.requests = 0
        self.estimated_cost = 0.0

    def authorize(
        self, *, model: str, tool: str | None = None, estimated_cost: float = 0.0
    ) -> None:
        if model not in self.policy.allowed_models:
            raise GatewayDenied(f"model is not allowed: {model}")
        if tool is not None and tool not in self.policy.allowed_tools:
            raise GatewayDenied(f"tool is not allowed: {tool}")
        if estimated_cost < 0:
            raise ValueError("estimated_cost must not be negative")
        if self.requests + 1 > self.policy.max_requests_per_run:
            raise GatewayDenied("gateway request budget exceeded")
        if self.estimated_cost + estimated_cost > self.policy.max_estimated_cost:
            raise GatewayDenied("gateway cost budget exceeded")
        self.requests += 1
        self.estimated_cost += estimated_cost


@dataclass(frozen=True, slots=True)
class GatewayExecutionReceipt:
    """Raw-prompt-free result of an approved deterministic provider call."""

    request_id: str
    service: str
    selected_model: str
    response_fingerprint: str
    policy_fingerprint: str


class DeterministicProviderGateway:
    """Exercise the provider seam without making an uncontrolled network call."""

    def __init__(self, budget: GatewayBudget) -> None:
        self._budget = budget

    def execute(
        self,
        *,
        request_id: str,
        service: str,
        model: str,
        prompt: str,
        estimated_cost: float = 0.0,
    ) -> GatewayExecutionReceipt:
        if not request_id.strip() or not service.strip() or not prompt.strip():
            raise GatewayDenied("gateway execution identity and prompt are required")
        self._budget.authorize(model=model, tool=service, estimated_cost=estimated_cost)
        prompt_fingerprint = hashlib.sha256(prompt.encode("utf-8")).hexdigest()
        return GatewayExecutionReceipt(
            request_id=request_id,
            service=service,
            selected_model=model,
            response_fingerprint=fingerprint(
                {"request_id": request_id, "model": model, "prompt": prompt_fingerprint}
            ),
            policy_fingerprint=fingerprint(self._budget.policy),
        )
