#!/usr/bin/env python3
"""V8.1 最小验收脚本（不依赖 pytest，不 import 业务依赖）"""

import ast
import json
import sys
from pathlib import Path

DATA_DIR = Path('/opt/daily_stock_analysis/data')
errors = []


def check(name, condition, msg=''):
    if not condition:
        errors.append(f'❌ {name}: {msg}')
        print(f'❌ {name}: {msg}')
    else:
        print(f'✅ {name}')


def parse_file(path: str):
    text = Path(path).read_text(encoding='utf-8')
    return text, ast.parse(text)


def extract_taxonomy(mod):
    for node in mod.body:
        if isinstance(node, ast.Assign):
            for t in node.targets:
                if isinstance(t, ast.Name) and t.id == 'PATTERN_TAXONOMY':
                    value = ast.literal_eval(node.value)
                    if isinstance(value, dict):
                        return value
    raise ValueError('PATTERN_TAXONOMY not found or not dict literal')


def fuzzy_match(raw_key: str, taxonomy_keys):
    if not raw_key:
        return None
    raw_tokens = set(raw_key.replace('-', '_').split('_'))
    best_key, best_score = None, 0
    for enum_key in taxonomy_keys:
        score = len(raw_tokens & set(enum_key.split('_')))
        if score > best_score:
            best_key = enum_key
            best_score = score
    return best_key if best_score >= 2 else None


source_files = [
    'self_reflection.py',
    'evolution_daemon.py',
    'llm_strategy.py',
    'migrate_pattern_library.py',
    'verify_v81.py',
]

parsed = {}
for f in source_files:
    try:
        text, mod = parse_file(f)
        parsed[f] = (text, mod)
        check(f'语法:{f}', True)
    except SyntaxError as e:
        check(f'语法:{f}', False, str(e))

taxonomy = {}
try:
    taxonomy = extract_taxonomy(parsed['self_reflection.py'][1])
    check('TAXONOMY解析', len(taxonomy) == 20, f'期望20个, 实际{len(taxonomy)}')
except Exception as e:
    check('TAXONOMY解析', False, str(e))

try:
    keys = list(taxonomy.keys())
    assert fuzzy_match('weak_market_failed_rebound_trap', keys) is not None
    assert fuzzy_match('opening_pulse_fail', keys) == 'opening_pulse_fail'
    assert fuzzy_match('completely_random_xyz', keys) is None
    check('模糊匹配', True)
except Exception as e:
    check('模糊匹配', False, str(e))

try:
    with open(DATA_DIR / 'pattern_library.json', 'r', encoding='utf-8') as f:
        lib = json.load(f)
    check('迁移标记', '__v81_migrated__' in lib, '未找到迁移标记')
    bad_keys = [k for k in lib if k != '__v81_migrated__' and k not in taxonomy]
    check('Key全在枚举中', len(bad_keys) == 0, f'异常key: {bad_keys}')
    has_audit = any(
        'raw_verdict' in ex
        for v in lib.values() if isinstance(v, dict)
        for ex in v.get('examples', [])
    )
    check('审计字段(raw_verdict)', has_audit, 'examples 中缺少 raw_verdict')

    conflicts = 0
    for pk, pv in lib.items():
        if str(pk).startswith('__') or not isinstance(pv, dict):
            continue
        for ex in pv.get('examples', []):
            rv = ex.get('raw_verdict', '')
            is_s = ex.get('is_success')
            if rv == 'CORRECT' and is_s is False:
                conflicts += 1
            if rv in ('WRONG', 'MISSED') and is_s is True:
                conflicts += 1
    check('无success冲突', conflicts == 0, f'{conflicts}条冲突')
except Exception as e:
    check('数据一致性', False, str(e))

try:
    llm_code = parsed['llm_strategy.py'][0]
    check('门槛调整', '_tc < 2' in llm_code, '未找到 _tc < 2')
except Exception as e:
    check('门槛检查', False, str(e))

try:
    evo_code = parsed['evolution_daemon.py'][0]
    check('pattern_warnings传参', 'pattern_warnings=pattern_warnings' in evo_code, '未找到 pattern_warnings 传参')
    check('LLM重试逻辑', 'max_retries = 2' in evo_code and 'attempt=' in evo_code, '未找到 retry 逻辑')
except Exception as e:
    check('主链路静态检查', False, str(e))

try:
    sr_code = parsed['self_reflection.py'][0]
    check('tag白名单', 'ALLOWED_MEMORY_TAGS' in sr_code and 'invalid_tag_skipped' in sr_code, '未找到后端 tag 白名单')
except Exception as e:
    check('tag白名单检查', False, str(e))

try:
    mg_code = parsed['migrate_pattern_library.py'][0]
    check('unmapped_rate闸门', 'unmapped_rate' in mg_code and 'sys.exit(2)' in mg_code, '未找到 >10% 禁止迁移逻辑')
except Exception as e:
    check('迁移闸门检查', False, str(e))

print('\n' + '=' * 40)
if errors:
    print(f'❌ 验收失败 ({len(errors)} 项)')
    for e in errors:
        print('  ' + e)
    sys.exit(1)
else:
    print('✅ 全部验收通过')
    sys.exit(0)
