"""Bounded, deterministic conflict review. Never infer a winner from row order."""
import hashlib
import json
from itertools import groupby

MAX_GROUPS = 40
MAX_MEMBERS = 500


def inspect(session, keys, limit):
    from .large_engine import q, ROW_ID_COL, _nonblank_cond, to_py_scalar
    schema = dict(session._fetch_schema())
    if not keys or len(set(keys)) != len(keys) or not set(keys) <= schema.keys():
        raise ValueError("Select valid, distinct key columns.")
    result = dict(key_columns=keys, columns=list(schema), groups=[], total_conflict_groups=0,
                  revision=session.revision)
    others = [c for c in schema if c not in keys]
    if not others:
        return result
    rid = q(ROW_ID_COL)
    key_sql = ", ".join(map(q, keys))
    other_sql = ", ".join(map(q, others))
    valid = " AND ".join(_nonblank_cond(c, schema[c]) for c in keys)
    # Compare complete tuples, including nulls. The group and row limits are for
    # presentation only. No group can be partially resolved.
    limit = min(MAX_GROUPS, max(1, int(limit)))
    groups = session.con.execute(f"""
        SELECT {key_sql}, count(*), count(*) OVER ()
        FROM data WHERE {valid}
        GROUP BY {key_sql}
        HAVING count(*) > 1 AND count(DISTINCT row({other_sql})) > 1
        ORDER BY min({rid}) LIMIT {limit}
    """).fetchall()
    if not groups:
        return result
    result["total_conflict_groups"] = int(groups[0][-1])
    if any(row[-2] > MAX_MEMBERS for row in groups):
        raise ValueError("A conflict has over 500 records. Refine the key before resolving it.")
    args = [v for row in groups for v in row[:-2]]
    where = " OR ".join("(" + " AND ".join(f"{q(c)} = ?" for c in keys) + ")" for _ in groups)
    selection = ", ".join(map(q, schema))
    records = session.con.execute(
        f"SELECT {rid}, {selection} FROM data WHERE {where} ORDER BY {key_sql}, {rid}", args
    ).fetchall()
    positions = [list(schema).index(k)+1 for k in keys]
    for values, members in groupby(records, key=lambda r: tuple(r[i] for i in positions)):
        batch = list(members)
        key = json.dumps([str(v) for v in values])
        fingerprint = hashlib.sha256(json.dumps([list(schema), batch], default=str).encode()).hexdigest()
        result["groups"].append({
            "group_key": key, "count": len(batch), "fingerprint": fingerprint,
            "key_label": " | ".join(f"{k}={v}" for k, v in zip(keys, values)),
            "records": [{"__row_num__": row[0], **{c: to_py_scalar(v) for c,v in zip(schema,row[1:])}}
                        for row in batch],
        })
    if len(result["groups"]) != len(groups):
        raise ValueError("Could not match every conflict group. No rows were changed.")
    return result


def resolve(session, params, keys):
    choices = params.get("choices") or {}
    if not choices:
        raise ValueError("Review conflicts and explicitly choose the rows to retain.")
    if params.get("conflict_reason") not in ("verified", "complete", "latest", "source"):
        raise ValueError("Choose a reason for keeping the selected records.")
    current = {g["group_key"]: g for g in inspect(session, keys, MAX_GROUPS)["groups"]}
    fingerprints = params.get("group_fingerprints")
    removed = []
    for key, choice in choices.items():
        group = current.get(key)
        if not group or (fingerprints is not None and fingerprints.get(key) != group["fingerprint"]):
            raise ValueError("Conflict records changed. Review the choices again.")
        ids = [r["__row_num__"] for r in group["records"]]
        if type(choice) is not int or choice not in ids:
            raise ValueError("Selected row does not belong to this conflict.")
        removed.extend(i for i in ids if i != choice)
    params["group_fingerprints"] = {k: current[k]["fingerprint"] for k in choices}
    return removed

