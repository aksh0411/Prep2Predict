"""DuckDB plans for transformations over the current table. No table writes here."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation

from .large_engine import (
    ROW_ID_COL, _PLACEHOLDER_SQL_LIST, _blank_cond, _is_numeric_dtype_str,
    _is_text_dtype_str, _num_expr, _safe_float, _unambiguous_currency_sql,
    _validate_regex, lit, q,
)


def _text_expr(name, cfg):
    """Compose null-propagating operations, keeping SQL size linear."""
    val = _unambiguous_currency_sql(name) if cfg.get("strip_currency") else q(name)
    if cfg.get("normalize_placeholders"):
        val = f"CASE WHEN LOWER(TRIM({val})) IN ({_PLACEHOLDER_SQL_LIST}) THEN NULL ELSE {val} END"
    if cfg.get("trim"):
        val = f"TRIM(REGEXP_REPLACE({val}, '\\s+', ' ', 'g'))"
    case = cfg.get("case", "keep")
    if case in ("upper", "lower"):
        val = f"{case}({val})"
    elif case == "title":
        val = (f"LIST_AGGREGATE(LIST_TRANSFORM(STRING_SPLIT(LOWER({val}), ' '), "
               "lambda w: UPPER(w[1]) || w[2:]), 'string_agg', ' ')")
    elif case != "keep":
        raise ValueError(f"Unknown case rule for '{name}'.")
    find = cfg.get("find")
    if find:
        replacement = lit(str(cfg.get("replace") or ""))
        if cfg.get("regex"):
            val = f"REGEXP_REPLACE({val}, {lit(_validate_regex(find))}, {replacement}, 'g')"
        else:
            val = f"REPLACE({val}, {lit(str(find))}, {replacement})"
    return val


def _fill_literal(con, col, dtype, value, mode, cfg):
    if _is_text_dtype_str(dtype):
        if mode == "custom":
            # Apply the same case and spacing rules to the replacement.
            fmt = {k: cfg[k] for k in ("trim", "case") if k in cfg}
            value = con.execute(f"SELECT {_text_expr(col, fmt)} FROM (SELECT ? AS {q(col)})",
                                [str(value)]).fetchone()[0]
        return lit(str(value))
    if _is_numeric_dtype_str(dtype):
        try:
            number = Decimal(str(value))
        except InvalidOperation:
            raise ValueError(f"Enter a finite numeric fill for '{col}'.") from None
        if not number.is_finite() or _safe_float(number) is None:
            raise ValueError(f"Enter a finite numeric fill for '{col}'.")
        # Never cast a fractional statistic back to an integer. Use DuckDB's
        # exact common decimal type so existing large integer IDs stay intact.
        if "INT" in dtype or "DECIMAL" in dtype:
            if number.as_tuple().exponent < -38 or number.adjusted() >= 38:
                raise ValueError(f"Fill for '{col}' exceeds decimal precision.")
            return format(number, "f")
        return f"CAST({lit(str(number))} AS DOUBLE)"
    if con.execute(f"SELECT TRY_CAST(? AS {dtype})", [str(value)]).fetchone()[0] is None:
        raise ValueError(f"Invalid {dtype} replacement for '{col}'.")
    return f"CAST({lit(str(value))} AS {dtype})"


def plan_columns(con, schema, rules):
    """Transform, drop, calculate all statistics on survivors, fill, then rename."""
    unknown = set(rules).difference(dict(schema))
    if unknown:
        raise ValueError(f"Unknown column(s): {', '.join(sorted(unknown))}")
    rid = q(ROW_ID_COL)
    projected, drop, aggregates, fills = [rid], [], [], []
    names = {ROW_ID_COL.casefold(), "__row_num__"}
    aliases = {}
    for col, dt in schema:
        cfg = rules.get(col) or {}
        if not isinstance(cfg, dict):
            raise ValueError(f"Invalid column rules for '{col}'.")
        alias = str(cfg.get("rename") or col).strip() if cfg.get("rename") else col
        if not alias or alias.casefold() in names:
            raise ValueError(f"Duplicate, empty or reserved column name '{alias}'.")
        names.add(alias.casefold())
        aliases[col] = alias
        val = _text_expr(col, cfg) if cfg and _is_text_dtype_str(dt) else q(col)
        projected.append(f"{val} AS {q(col)}")
        mode = cfg.get("missing", "inherit")
        blank = _blank_cond(col, dt)
        if mode == "drop":
            drop.append(blank)
        elif mode in ("mean", "median", "mode", "custom"):
            fills.append((col, dt, mode, cfg))
            aggregates.append(f"COUNT(*) FILTER (WHERE {blank})")
            if mode in ("mean", "median"):
                nx = _num_expr(col, dt)
                agg = "AVG" if mode == "mean" else "MEDIAN"
                aggregates.append(f"{agg}({nx}) FILTER (WHERE isfinite({nx}))")
            elif mode == "mode":
                aggregates.append(f"MODE({q(col)} ORDER BY {rid}) FILTER (WHERE NOT {blank})")
            else:
                aggregates.append("NULL")
        elif mode not in ("inherit", "keep"):
            raise ValueError(f"Unknown missing-value rule for '{col}'.")

    source = f"(SELECT {', '.join(projected)} FROM data)"
    if drop:
        source = f"(SELECT * FROM {source} WHERE NOT ({' OR '.join(drop)}))"
    expressions = {}
    filled = 0
    if fills:
        stats = iter(con.execute(f"SELECT {', '.join(aggregates)} FROM {source}").fetchone())
        for col, dt, mode, cfg in fills:
            count, value = next(stats), next(stats)
            if not count:
                continue
            if mode == "custom":
                value = cfg.get("custom_value")
                if value is None or not str(value).strip():
                    raise ValueError(f"Enter a non-blank fill for '{col}'.")
            elif value is None:
                continue
            elif mode in ("mean", "median"):
                if _safe_float(value) is None:
                    raise ValueError(f"Cannot compute a finite {mode} for '{col}'.")
                value = round(value, 4)
            fill = _fill_literal(con, col, dt, value, mode, cfg)
            expressions[col] = f"CASE WHEN {_blank_cond(col, dt)} THEN {fill} ELSE {q(col)} END"
            filled += count
    output = [rid] + [f"{expressions.get(c, q(c))} AS {q(aliases[c])}" for c, _ in schema]
    return f"SELECT {', '.join(output)} FROM {source}", filled


def plan_casts(con, cast_map, *, detect=False, cleanup=False):
    """Check every nonblank value before committing a type inferred from a sample."""
    types = {"int": "BIGINT", "float": "DOUBLE", "date": "DATE", "timestamp": "TIMESTAMP",
             "bool": "BOOLEAN", "string": "VARCHAR", "category": "VARCHAR"}
    checks, expressions, warnings = [], {}, []
    for col, kind in cast_map.items():
        if kind not in types:
            raise ValueError(f"Unknown target type '{kind}'.")
        if types[kind] == "VARCHAR":
            expressions[col] = f"CAST({q(col)} AS VARCHAR)"
            continue
        val = _unambiguous_currency_sql(col) if cleanup else q(col)
        text = f"NULLIF(TRIM(CAST({val} AS VARCHAR)), '')"
        expr = f"TRY_CAST({text} AS {types[kind]})"
        unsafe = [f"{expr} IS NULL"]
        if kind == "int":
            unsafe.append(f"NOT REGEXP_FULL_MATCH({text}, '[-+]?[0-9]+([.]0+)?')")
        if kind == "date":
            unsafe.append(f"NOT REGEXP_FULL_MATCH({text}, '[0-9]{{4}}[-/][0-9]{{1,2}}[-/][0-9]{{1,2}}')")
        if kind == "timestamp":
            unsafe.append(f"NOT REGEXP_FULL_MATCH({text}, '[0-9]{{4}}[-/][0-9]{{1,2}}[-/][0-9]{{1,2}}([ T][0-9]{{2}}:[0-9]{{2}}(:[0-9]{{2}}([.][0-9]{{1,6}})?)?)?')")
        if (detect or cleanup) and kind in ("int", "float"):
            unsafe.append(f"REGEXP_FULL_MATCH({text}, '[-+]?0[0-9]+')")
            if kind == "float":
                unsafe.append(f"NOT isfinite({expr}) OR ABS({expr}) > 9007199254740991")
        checks.append((col, f"COUNT(*) FILTER (WHERE {text} IS NOT NULL AND ({' OR '.join(unsafe)}))"))
        expressions[col] = expr
    if checks:
        counts = con.execute(f"SELECT {', '.join(sql for _, sql in checks)} FROM data").fetchone()
        for (col, _), count in zip(checks, counts):
            if not count:
                continue
            if cleanup:
                expressions[col] = _unambiguous_currency_sql(col)
                warnings.append(f"Kept '{col}' as text to preserve {count} ambiguous or invalid value(s).")
            elif detect:
                del expressions[col]
                warnings.append(f"Skipped '{col}': {count} value(s) cannot be converted safely.")
            else:
                raise ValueError(f"Cannot cast '{col}' to {cast_map[col]} without losing {count} value(s).")
    return expressions, warnings
