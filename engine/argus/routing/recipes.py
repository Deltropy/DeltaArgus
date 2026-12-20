"""RECIPES.md domain acquisition recipe reader, writer, and downgrade cooldown helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from argus.contracts import AcquisitionTier

_VALID_TIERS: dict[str, AcquisitionTier] = {t.value.lower(): t for t in AcquisitionTier}


@dataclass(frozen=True)
class DomainRecipe:
    """Parsed row from workspace/memory/RECIPES.md."""

    domain: str
    active_tier: AcquisitionTier | None
    raw_tier: str
    downgrade_feasible: bool | None
    notes: str
    cooldown_until: date | None
    last_verified: date | None


def _clean_cell(raw: str) -> str:
    return raw.strip().strip("`").strip()


def _parse_iso_date(raw: str) -> date | None:
    cleaned = _clean_cell(raw)
    if not cleaned or cleaned in ("-", "n/a", "none"):
        return None
    try:
        return date.fromisoformat(cleaned[:10])
    except ValueError:
        return None


def _parse_bool_optional(raw: str) -> bool | None:
    cleaned = _clean_cell(raw).lower()
    if cleaned == "true":
        return True
    if cleaned == "false":
        return False
    return None


def _parse_tier(raw: str) -> AcquisitionTier | None:
    cleaned = _clean_cell(raw).lower()
    return _VALID_TIERS.get(cleaned)


def parse_recipes_markdown(content: str) -> dict[str, DomainRecipe]:
    """Parse RECIPES.md markdown table into a domain-keyed dictionary."""
    recipes: dict[str, DomainRecipe] = {}
    for line in content.splitlines():
        stripped = line.strip()
        if not stripped.startswith("|") or not stripped.endswith("|"):
            continue
        cells = [c.strip() for c in stripped.strip("|").split("|")]
        if len(cells) < 6:
            continue
        domain = _clean_cell(cells[0]).lower()
        if not domain or domain == "domain" or set(domain) <= {":", "-", " "}:
            continue
        raw_tier = _clean_cell(cells[1])
        recipes[domain] = DomainRecipe(
            domain=domain,
            active_tier=_parse_tier(raw_tier),
            raw_tier=raw_tier,
            downgrade_feasible=_parse_bool_optional(cells[2]),
            notes=cells[3].strip(),
            cooldown_until=_parse_iso_date(cells[4]),
            last_verified=_parse_iso_date(cells[5]),
        )
    return recipes


def load_recipes(workspace_root: Path) -> dict[str, DomainRecipe]:
    """Load all domain acquisition recipes from workspace/memory/RECIPES.md."""
    recipes_path = workspace_root / "memory" / "RECIPES.md"
    if not recipes_path.exists():
        return {}
    return parse_recipes_markdown(recipes_path.read_text(encoding="utf-8"))


def lookup_recipe(workspace_root: Path, domain: str) -> DomainRecipe | None:
    """Look up a domain recipe by exact host or www.-normalized fallback."""
    key = domain.strip().lower()
    if not key:
        return None
    recipes = load_recipes(workspace_root)
    if key in recipes:
        return recipes[key]
    alt = key.removeprefix("www.") if key.startswith("www.") else f"www.{key}"
    return recipes.get(alt)


def is_in_downgrade_cooldown(recipe: DomainRecipe | None, *, today: date | None = None) -> bool:
    """True when a domain is marked downgrade_feasible=false and still inside its cooldown window."""
    if recipe is None or recipe.downgrade_feasible is not False or recipe.cooldown_until is None:
        return False
    ref_day = today or datetime.now(UTC).date()
    return recipe.cooldown_until >= ref_day


def update_recipes_md(
    workspace_root: Path,
    *,
    domain: str,
    active_tier: AcquisitionTier,
    downgrade_feasible: bool | None,
    notes: str,
    cooldown_until: str = "-",
) -> Path:
    """Insert or update a domain row in workspace/memory/RECIPES.md."""
    recipes_path = workspace_root / "memory" / "RECIPES.md"
    recipes_path.parent.mkdir(parents=True, exist_ok=True)
    today = datetime.now(UTC).strftime("%Y-%m-%d")
    feas_str = "n/a" if downgrade_feasible is None else ("true" if downgrade_feasible else "false")
    clean_domain = domain.strip().lower()
    cooldown_cell = f"`{cooldown_until}`" if cooldown_until not in ("-", "") and not cooldown_until.startswith("`") else (cooldown_until or "-")
    new_row = (
        f"| `{clean_domain}` | `{active_tier.value}` | `{feas_str}` | {notes.replace('|', '/')} | "
        f"{cooldown_cell} | `{today}` |"
    )

    if not recipes_path.exists():
        header = (
            "# RECIPES.md — 域名采集配方索引（Domain → L0a–L3）\n\n"
            "| Domain | Active Tier | Downgrade Feasible | Required Headers / Notes | Cooldown Until | Last Verified |\n"
            "| :--- | :--- | :--- | :--- | :--- | :--- |\n"
        )
        recipes_path.write_text(header + new_row + "\n", encoding="utf-8")
        return recipes_path

    lines = recipes_path.read_text(encoding="utf-8").splitlines()
    marker = f"| `{clean_domain}` |"
    replaced = False
    for idx, line in enumerate(lines):
        if line.strip().lower().startswith(marker):
            lines[idx] = new_row
            replaced = True
            break
    if not replaced:
        lines.append(new_row)
    recipes_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return recipes_path
