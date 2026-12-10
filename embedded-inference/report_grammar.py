"""GBNF controls the shape. Qwen selects risk, evidence pointers and the wording."""
import json

def literal(value):
    return json.dumps(value)

def pattern(parts):
    return " ".join(literal(item[1:]) if item.startswith("=") else item for item in parts)

def fact_paths(value, prefix=""):
    if isinstance(value, dict):
        for key, child in value.items():
            escaped = key.replace("~", "~0").replace("/", "~1")
            yield from fact_paths(child, prefix + "/" + escaped)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from fact_paths(child, prefix + "/" + str(index))
    elif value is not None:
        yield prefix

def grammar_for(phase, snapshot):
    if phase == "review":
        return "\n".join([
            "root ::= " + pattern(['={"decision":', 'decision', '=,"reason":', 'reason', '=}']),
            "decision ::= " + " | ".join(literal(json.dumps(v)) for v in ("confirm","unchanged","defer")),
            r'reason ::= "\"" [^"\\\x00-\x20] [^"\\\x00-\x1f]* "\""',
        ]) + "\n"
    if phase == "assessment":
        parts = ['={"overall_risk":', 'risk', '=,"facts":[', 'fact', '("," fact)?', '=],"risk_factors":',
                 'optionalstrings', '=,"evidence_gaps":', 'strings', '=,"confidence":', 'confidence', '=}']
    elif phase == "advice":
        parts = ['={"actions":[', 'action', '("," action)?', '=],"watch_items":', 'strings', '=,"limitations":', 'strings', '=}']
    else:
        raise ValueError(phase)
    def choices(values):
        return " | ".join(literal(json.dumps(v)) for v in values)
    return "\n".join([
        "root ::= " + pattern(parts),
        "action ::= " + pattern(['={"action":', 'string', '=,"target":', 'string', '=,"rationale":',
                                'string', '=,"condition":', 'string', '=}']),
        "risk ::= " + choices(["low","moderate","high","unknown"]),
        "confidence ::= " + choices(["low","medium","high"]),
        "fact ::= " + choices(sorted(fact_paths(snapshot))) if phase == "assessment" else 'fact ::= "null"',
        r'string ::= "\"" [一-龥] [^"\\\x00-\x1f]+ "\""',
        'optionalstrings ::= "[]" | strings',
        r'strings ::= "[" string ("," string)? "]"'
    ]) + "\n"
