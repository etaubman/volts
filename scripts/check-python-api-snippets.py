"""Check Python API snippets against client source without importing runtime deps."""

from __future__ import annotations

import ast
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNIPPET = ROOT / "scripts" / "api-snippets" / "python_snippets.py"
CLIENT = ROOT / "clients" / "python"


def fail(message: str) -> None:
    print(message, file=sys.stderr)
    raise SystemExit(1)


def parse(path: pathlib.Path) -> ast.AST:
    try:
        source = path.read_text(encoding="utf-8")
        compile(source, str(path), "exec")
        return ast.parse(source, filename=str(path))
    except (OSError, SyntaxError) as error:
        fail(f"{path}: {error}")


def module_file(name: str) -> pathlib.Path:
    relative = pathlib.Path(*name.split("."))
    module = CLIENT / f"{relative}.py"
    package = CLIENT / relative / "__init__.py"
    if module.is_file():
        return module
    if package.is_file():
        return package
    fail(f"Python client module not found: {name}")


def assigned_names(node: ast.AST) -> set[str]:
    names: set[str] = set()
    if isinstance(node, ast.Name):
        names.add(node.id)
    elif isinstance(node, (ast.Tuple, ast.List)):
        for element in node.elts:
            names.update(assigned_names(element))
    return names


def module_exports(name: str, seen: set[str] | None = None) -> dict[str, tuple[str, str]]:
    """Map exported names to (defining module, original name)."""
    seen = seen if seen is not None else set()
    if name in seen:
        return {}
    seen.add(name)
    tree = parse(module_file(name))
    exports: dict[str, tuple[str, str]] = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            exports[node.name] = (name, node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                for exported in assigned_names(target):
                    exports[exported] = (name, exported)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            exports[node.target.id] = (name, node.target.id)
        elif isinstance(node, ast.ImportFrom) and node.module:
            origin = node.module
            if node.level:
                package = name.rsplit(".", node.level)[0] if "." in name else name
                origin = f"{package}.{node.module}" if node.module else package
            if origin == "volts_client" or origin.startswith("volts_client."):
                imported = module_exports(origin, seen)
                for alias in node.names:
                    if alias.name == "*":
                        exports.update(imported)
                    elif alias.name in imported:
                        exports[alias.asname or alias.name] = imported[alias.name]
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "volts_client" or alias.name.startswith("volts_client."):
                    exports[alias.asname or alias.name.split(".")[-1]] = (alias.name, alias.name)
    return exports


def class_methods(module: str, class_name: str) -> set[str]:
    tree = parse(module_file(module))
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            return {
                child.name
                for child in node.body
                if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
            }
    fail(f"{module} does not define class {class_name}")


def annotation_name(node: ast.AST | None) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def check_snippet() -> None:
    tree = parse(SNIPPET)
    imported: dict[str, tuple[str, str]] = {}
    instances: dict[str, tuple[str, str]] = {}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "volts_client" or alias.name.startswith("volts_client."):
                    module_file(alias.name)
                    imported[alias.asname or alias.name.split(".")[-1]] = (alias.name, alias.name)
        elif isinstance(node, ast.ImportFrom):
            if not node.module or not (
                node.module == "volts_client" or node.module.startswith("volts_client.")
            ):
                continue
            exports = module_exports(node.module)
            for alias in node.names:
                if alias.name == "*":
                    imported.update(exports)
                    continue
                if alias.name not in exports:
                    fail(f"{SNIPPET}: {node.module} does not export {alias.name}")
                imported[alias.asname or alias.name] = exports[alias.name]

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for arg in [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]:
                annotated = annotation_name(arg.annotation)
                if annotated in imported:
                    instances[arg.arg] = imported[annotated]
        elif isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            callee = node.value.func
            class_name = callee.id if isinstance(callee, ast.Name) else None
            if class_name in imported:
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        instances[target.id] = imported[class_name]

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            continue
        owner = node.func.value
        if not isinstance(owner, ast.Name) or owner.id not in instances:
            continue
        module, class_name = instances[owner.id]
        methods = class_methods(module, class_name)
        if node.func.attr not in methods:
            fail(f"{SNIPPET}: {class_name} has no method {node.func.attr}")

    if "VoltsSession" not in imported and not any(
        origin[1] == "VoltsSession" for origin in imported.values()
    ):
        fail(f"{SNIPPET}: expected an import of VoltsSession")


if __name__ == "__main__":
    parse(SNIPPET)
    for path in sorted((CLIENT / "volts_client").glob("*.py")):
        parse(path)
    check_snippet()
    print(f"Python API snippets match {CLIENT / 'volts_client'} without importing runtime dependencies")
