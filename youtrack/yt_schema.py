"""Build explicit YouTrack field selections from the installation's public OpenAPI."""
from dataclasses import dataclass, field
from functools import lru_cache
import json
from pathlib import Path


# These relationships have a paginated endpoint, or are derivable from the
# opposite edge. Don't embed an unbounded copy in each inventory record.
SEPARATE = {
    "Issue": {"attachments", "comments", "customFields", "links", "tags"},
    "Article": {"childArticles", "comments", "attachments", "tags"},
    "IssueComment": {"reactions"}, "ArticleComment": {"reactions"},
    "IssueLink": {"issues", "trimmedIssues"}, "IssueTimeTracker": {"workItems"},
    "Project": {"issues", "customFields"}, "UserGroup": {"users"},
    "ProjectTeam": {"users", "ownUsers", "groups"},
    "User": {"tags", "savedQueries", "profiles"}, "Me": {"tags", "savedQueries", "profiles"},
    "Tag": {"issues"}, "SavedQuery": {"issues"}, "Agile": {"sprints"},
    "CustomField": {"instances", "fieldDefaults"},
    **{name + "Bundle": {"values", "individuals", "groups", "aggregatedUsers"}
       for name in ("Build", "Enum", "Owned", "State", "User", "Version")},
}
IDENTITY = ("$type", "id", "idReadable", "name", "localizedName", "shortName", "login",
            "fullName", "ringId", "presentation")
REFERENCES = {"Issue", "Article", "BaseArticle", "Project", "User", "UserGroup",
              "ProjectTeam", "Agile", "Sprint", "IssueComment", "ArticleComment",
              "CustomField", "ProjectCustomField", "Role", "Permission", "IssueWorkItem"}
# YouTrack returns strings/numbers unchanged when a mixed field is projected.
# For object-valued variants request the actual value, not just its database ID.
MIXED = ("$type,id,name,localizedName,login,fullName,ringId,presentation,minutes,"
         "text,markdownText,idReadable,summary,isResolved,archived,releaseDate,"
         "released,buildLink,assembleDate,color(id,background,foreground),"
         "description,ordinal,owner(id,login),date,created,updated,url,size,"
         "duration(minutes,presentation),author(id,login)")
OMIT = {"base64Content", "sslKey", "license"}


def selections(fields):
    """Split a projection without breaking nested fields such as leader(id,name)."""
    start = depth = 0
    for i, char in enumerate(fields):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif char == "," and not depth:
            yield fields[start:i]
            start = i + 1
    yield fields[start:]


def narrow_fields(fields, accepts, prefix=""):
    """Bisect failed groups, retaining healthy siblings and nested IDs."""
    parts = list(selections(fields))
    omitted = []
    identity = ["id"] if "id" in parts else []

    def check(group):
        return accepts(",".join(identity + group))

    def keep(group):
        if not group:
            return []
        if len(group) > 1:
            mid = len(group) // 2
            return test(group[:mid]) + test(group[mid:])
        name, _, inner = group[0].partition("(")
        if inner:
            def nested(projection):
                return check([f"{name}({projection})"])

            children = inner[:-1]
            if "id" not in selections(children) or nested("id"):
                reduced, missing = narrow_fields(children, nested, prefix + name + ".")
                if reduced:
                    omitted.extend(missing)
                    return [f"{name}({reduced})"]
        omitted.append(prefix + name)
        return []

    def test(group):
        return group if check(group) else keep(group)

    remaining = [part for part in parts if part != "id"]
    # Small groups benefit from individual probes, especially with several failures.
    good = ([item for part in remaining for item in test([part])]
            if len(remaining) <= 4 else keep(remaining))
    return ",".join(identity + good), omitted


def ref(spec):
    return spec.get("items", spec).get("$ref", "").rsplit("/", 1)[-1]


class Catalog:
    def __init__(self, schema):
        try:
            self.paths = schema["paths"]
            self.types = schema["components"]["schemas"]
        except (KeyError, TypeError) as exc:
            raise ValueError("Expected the YouTrack OpenAPI description at <site>/api/openapi.json") from exc

    @lru_cache(maxsize=None)
    def properties(self, name):
        model = self.types[name]
        result = dict(model.get("properties", {}))
        for base in model.get("allOf", []):
            result.update(self.properties(ref(base)) if ref(base) else base.get("properties", {}))
        return result

    @lru_cache(maxsize=None)
    def fields(self, name, depth=0, ancestors=()):
        props = self.properties(name).copy()
        # The API accepts a union of fields across concrete variants.
        for child in self.types[name].get("discriminator", {}).get("mapping", {}).values():
            for key, spec in self.properties(child.rsplit("/", 1)[-1]).items():
                props.setdefault(key, spec)
        if depth and (name in REFERENCES or name in ancestors or depth >= 3):
            return ",".join(key for key in IDENTITY if key in props) or "id"
        selected = []
        for key, spec in props.items():
            if key in OMIT or key in SEPARATE.get(name, ()):
                continue
            target = ref(spec)
            if name in {"ActivityItem", "IssueCustomField"} and key in {"added", "removed", "target", "value"}:
                inner = MIXED
            elif target:
                inner = self.fields(target, depth + 1, ancestors + (name,))
            else:
                inner = ""
            selected.append(f"{key}({inner})" if inner else key)
        return ",".join(selected)

    def supports(self, path):
        return "get" in self.paths.get("/" + path, {})

    def model(self, path):
        get = self.paths["/" + path]["get"]
        schema = get["responses"]["200"]["content"]["application/json"]["schema"]
        return ref(schema), schema.get("type") == "array"

    def response(self, path):
        name, collection = self.model(path)
        return self.fields(name), collection


@dataclass
class ReadPlan:
    """Only GET templates and projections, never server URLs, examples or response data."""
    version: str | None
    collections: dict[str, str]
    objects: dict[str, str]
    projections: dict[str, str]
    supplemental: dict[str, tuple[str, bool]] = field(default_factory=dict)
    unsupported_group_fields: dict[str, list[str]] = field(default_factory=dict)

    @classmethod
    def from_openapi(cls, schema, templates):
        catalog = Catalog(schema)
        plan = cls(schema.get("info", {}).get("version"), {}, {}, {})
        for path in sorted(templates):
            if not catalog.supports(path):
                continue
            if path.endswith("activitiesPage"):
                # history() builds the cursor envelope itself.
                name, collection = "ActivityItem", False
            else:
                name, collection = catalog.model(path)
            routes = plan.collections if collection else plan.objects
            routes[path] = name
            plan.projections[name] = catalog.fields(name)
        if not plan.collections.get("issues") or not plan.projections[plan.collections["issues"]]:
            raise ValueError("Missing YouTrack issues collection or fields")
        # /groups lists several subtypes under one set of routes. Only skip
        # known inapplicable relations when the server's own schema agrees.
        variants = catalog.types.get("UserGroup", {}).get("discriminator", {}).get("mapping", {})
        for kind in ("ProjectTeam", "AllUsersGroup", "RegisteredUsersGroup"):
            if kind in variants and kind in catalog.types:
                children = ("subGroups",) if kind == "ProjectTeam" else ("subGroups", "ownUsers")
                plan.unsupported_group_fields[kind] = [k for k in children if k not in catalog.properties(kind)]
        return plan

    @classmethod
    def bundled(cls):
        path = Path(__file__).with_name("yt_fallback.json")
        return cls(**json.loads(path.read_text(encoding="utf-8")))

    def supports(self, path):
        return path in self.collections or path in self.objects or path in self.supplemental

    def supplement(self, missing):
        """Probe omitted GET routes only. Keep the installation's projections on all advertised routes."""
        bundled = self.bundled()
        for path in missing:
            if bundled.supports(path):
                self.supplemental[path] = bundled.response(path)

    def fields(self, name):
        return self.projections[name]

    def response(self, path):
        if path in self.supplemental:
            return self.supplemental[path]
        name = self.collections.get(path) or self.objects[path]
        return self.fields(name), path in self.collections
