"""Static Python AST validator for untrusted / agent-generated L0 fetcher scripts."""

from __future__ import annotations

import ast
from dataclasses import dataclass

FORBIDDEN_MODULES = frozenset(
    {
        "os",
        "sys",
        "subprocess",
        "shutil",
        "socket",
        "ctypes",
        "pickle",
        "importlib",
        "builtins",
        "pty",
        "signal",
        "pathlib",
        "io",
        "tempfile",
        "multiprocessing",
        "threading",
        "urllib",
        "http",
        "ftplib",
        "smtplib",
        "telnetlib",
        "webbrowser",
    }
)

ALLOWED_SUBMODULES = frozenset({"urllib.parse"})

FORBIDDEN_CALLS = frozenset({"eval", "exec", "compile", "__import__", "open", "breakpoint", "input"})


def _is_forbidden_module(module_name: str) -> bool:
    if module_name in ALLOWED_SUBMODULES:
        return False
    root_mod = module_name.split(".", 1)[0]
    return root_mod in FORBIDDEN_MODULES


@dataclass(frozen=True)
class ASTValidationResult:
    ok: bool
    violations: list[str]


def validate_fetcher_ast(source_code: str) -> ASTValidationResult:
    """Reject dangerous imports, shell/fs access, dynamic code execution, and dunder escapes."""
    violations: list[str] = []
    try:
        tree = ast.parse(source_code)
    except SyntaxError as exc:
        return ASTValidationResult(ok=False, violations=[f"SyntaxError at line {exc.lineno}: {exc.msg}"])

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _is_forbidden_module(alias.name):
                    violations.append(f"Line {node.lineno}: forbidden import '{alias.name}'")
        elif isinstance(node, ast.ImportFrom):
            if node.module and _is_forbidden_module(node.module):
                violations.append(f"Line {node.lineno}: forbidden import from '{node.module}'")
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in FORBIDDEN_CALLS:
                violations.append(f"Line {node.lineno}: forbidden builtin call '{node.func.id}'")
            elif isinstance(node.func, ast.Attribute) and node.func.attr in FORBIDDEN_CALLS:
                is_re_compile = (
                    node.func.attr == "compile"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "re"
                )
                if not is_re_compile:
                    violations.append(f"Line {node.lineno}: forbidden attribute call '.{node.func.attr}'")
        elif isinstance(node, ast.Attribute) and node.attr.startswith("__") and node.attr.endswith("__"):
            violations.append(f"Line {node.lineno}: forbidden dunder attribute access '.{node.attr}'")

    return ASTValidationResult(ok=len(violations) == 0, violations=violations)
