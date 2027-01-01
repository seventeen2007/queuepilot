"""Explicit, bounded and deterministic demonstration jobs. No shell or network."""
import hashlib
import json
import math

MAX_PAYLOAD = 64 * 1024
KINDS = ('sum', 'uppercase', 'sha256', 'wordcount')


def canonical(payload, *, max_bytes=MAX_PAYLOAD):
    try:
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
        if len(encoded.encode('utf-8')) > max_bytes:
            raise ValueError(f'JSON exceeds {max_bytes} bytes')
        return encoded
    except (TypeError, OverflowError, UnicodeError, RecursionError) as exc:
        raise ValueError('invalid JSON payload') from exc


def validate(kind, payload):
    if kind not in KINDS:
        raise ValueError('unknown job kind')
    canonical(payload)
    if kind == 'sum':
        if not isinstance(payload, dict) or set(payload) != {'numbers'}:
            raise ValueError('sum requires {"numbers": [...]}')
        numbers = payload['numbers']
        if not isinstance(numbers, list) or len(numbers) > 1000:
            raise ValueError('numbers must be an array of at most 1000 values')
        if any(type(n) not in (int, float) or abs(n) > 10**12 or not math.isfinite(n) for n in numbers):
            raise ValueError('numbers must be finite and within +/-1e12')
    elif not isinstance(payload, dict) or set(payload) != {'text'} or not isinstance(payload['text'], str):
        raise ValueError(f'{kind} requires {{"text": "..."}}')
    return canonical(payload)


def run(kind, payload):
    validate(kind, payload)
    if kind == 'sum':
        return {'total': math.fsum(payload['numbers']), 'count': len(payload['numbers'])}
    raw = payload['text']
    if kind == 'uppercase':
        return {'text': raw.upper()}
    if kind == 'sha256':
        return {'sha256': hashlib.sha256(raw.encode()).hexdigest()}
    return {'words': len(raw.split()), 'characters': len(raw)}
