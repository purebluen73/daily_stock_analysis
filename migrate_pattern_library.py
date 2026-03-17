#!/usr/bin/env python3
"""
V8.1 pattern_library 迁移脚本
"""

import argparse
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

DATA_DIR = Path('/opt/daily_stock_analysis/data')
PL_PATH = DATA_DIR / 'pattern_library.json'
MIGRATED_MARKER = '__v81_migrated__'

MIGRATION_MAP = {
    'shrink_rotation_hot_sector_false_rebound': 'morning_trap_rebound',
    'weak_market_failed_reclaim_trap': 'morning_trap_rebound',
    'weak_market_failed_rebound_trap': 'morning_trap_rebound',
    'weak_market_followup_trap': 'morning_trap_rebound',
    'weak_market_distribution_trap_rebound_fail': 'morning_trap_rebound',
    'weak_market_followup_trap_rebound_below_resistance': 'morning_trap_rebound',
    'weak_market_phaseE_trap_bounce': 'morning_trap_rebound',
    'weak_market_failed_repair_trap': 'morning_trap_rebound',
    'weak_market_intraday_pulse_fail': 'morning_trap_rebound',
    'weak_market_trap_breakdown': 'morning_trap_rebound',

    'weak_market_failed_reclaim': 'false_reclaim_support',
    'weak_market_high_position_failed_reclaim': 'false_reclaim_support',
    'weak_market_high_upper_shadow_failed_reclaim': 'false_reclaim_support',
    'weak_market_quant_pulse_failed_reclaim': 'false_reclaim_support',
    'weak_market_failed_reclaim_after_blowoff': 'false_reclaim_support',
    'weak_market_high_position_false_reclaim': 'false_reclaim_support',
    'weak_env_failed_breakout_distribution': 'false_reclaim_support',

    'weak_market_pressure_fail': 'pressure_reject',
    'weak_market_high_position_pressure_rejection': 'pressure_reject',
    'weak_market_failed_repair_near_pressure': 'pressure_reject',
    'weak_market_high_level_energy_failed_breakout': 'pressure_reject',
    'weak_market_failed_repair_under_pressure': 'pressure_reject',
    'weak_market_pressure_repair_pulse': 'pressure_reject',
    'weak_market_high_open_repair_not_chase': 'pressure_reject',

    'weak_env_afternoon_rebound_high_deviation': 'afternoon_fade',
    'weak_market_breakdown_rebound_fail': 'afternoon_fade',
    'weak_market_breakdown_failed_rebound': 'afternoon_fade',

    'weak_market_failed_rebound': 'weak_market_drag',
    'weak_market_failed_rebound_below_key_level': 'weak_market_drag',
    'weak_market_follower_failed_rebound': 'weak_market_drag',
    'weak_market_follower_failed_repair': 'weak_market_drag',
    'weak_market_noncore_failed_rebound': 'weak_market_drag',
    'weak_market_nonmainline_failed_rebound': 'weak_market_drag',
    'weak_market_nonmainline_breakdown': 'weak_market_drag',
    'weak_market_high_level_failed_rebound': 'weak_market_drag',
    'weak_market_phaseE_rebound_fail': 'weak_market_drag',
    'weak_market_failed_rebound_breakdown': 'weak_market_drag',
    'weak_follow_quant_selloff_break_support': 'weak_market_drag',
    'weak_env_failed_rebound_below_keylevel': 'weak_market_drag',
    'weak_env_broken_support_rebound_fail': 'weak_market_drag',

    'shrink_rebound_lowopen_panic_reversal': 'gap_down_panic_reversal',
    'weak_market_oversold_gapdown_repair': 'gap_down_panic_reversal',
    'weak_market_low_open_reclaim_breakout': 'gap_down_panic_reversal',
    'weak_env_trap_gapdown_failed_reclaim': 'gap_down_panic_reversal',

    'shrink_rebound_lowopen_vol_spike_no_follow': 'vol_spike_fake_breakout',
    'weak_market_high_deviation_breakout': 'vol_spike_fake_breakout',
    'weak_market_broken_support_quant_pulse': 'vol_spike_fake_breakout',
    'weak_market_under_breaker_quant_pulse': 'vol_spike_fake_breakout',
    'weak_market_quant_pulse_failed_rebound': 'vol_spike_fake_breakout',
    'weak_market_reclaim_support_pulse_repair': 'vol_spike_fake_breakout',

    'weak_market_quant_pulse_true_breakout': 'vol_spike_breakout',
    'weak_env_early_reclaim_limitup': 'vol_spike_breakout',
    'weak_market_trap_prone_rebound_fail': 'vol_spike_breakout',

    'weak_market_high_divergence_break_support': 'trend_break_waterfall',
    'weak_market_high_spec_breakdown': 'trend_break_waterfall',
    'weak_index_hightrend_gapdown_fail_reclaim': 'trend_break_waterfall',

    'weak_sentiment_strong_leader_gapup_overbought': 'gap_up_fail',

    # -> supplemental merge set (V8.1 unmapped convergence)
    'weak_rotation_high_open_rebound_fail': 'high_open_fade',
    'weak_env_independent_vol_breakout': 'vol_spike_fake_breakout',
    'shrink_rebound_high_open_pulse_chase_trap': 'morning_trap_rebound',
    'weak_rotation_low_open_flush_reversal': 'gap_down_panic_reversal',
    'shrinking_rotation_leader_no_chase': 'high_open_fade',
    'shrink_rebound_high_open_pulse_no_chase': 'high_open_fade',
    'weak_rebound_false_volume_signal': 'morning_trap_rebound',
    'shrink_rebound_high_open_overbought_leader': 'high_open_fade',
    'shrinking_rebound_nonmainline_highvol_fade': 'afternoon_fade',
    'shrink_rebound_nonmainline_failed_attack': 'morning_trap_rebound',
    'shrink_rotation_early_volume_trap': 'morning_trap_rebound',
    'weak_rebound_oversold_dipbuy': 'oversold_repair',
    'weak_rebound_high_open_volume_trap': 'morning_trap_rebound',
    'shrinking_rotation_nonmainline_morning_spike_fade': 'afternoon_fade',
    'shrink_rebound_high_deviation_pulse': 'opening_pulse_fail',
    'shrink_rebound_nonmain_morning_spike_fade': 'afternoon_fade',
    'shrink_rotation_lowopen_rebound': 'gap_down_panic_reversal',
    'weak_env_pullback_buy_fail': 'weak_market_drag',
    'weak_sentiment_independent_acceleration': 'opening_pulse_breakout',
    'weak_env_true_leader_acceleration': 'opening_pulse_breakout',
    'weak_market_trap_prone_reclaim_fail': 'false_reclaim_support',
    'weak_env_high_open_volume_trend': 'high_open_fade',
    'weak_env_high_open_failed_breakout': 'high_open_fade',
    '震荡市_天量上影后高开冲高未过强弱线': 'pressure_reject',
    'weak_market_followup_fail_reclaim': 'false_reclaim_support',
    'weak_market_nonleader_volume_spike_wait': 'vol_spike_fake_breakout',
    'weak_market_failed_breakout_rebound': 'weak_market_drag',
    'weak_market_failed_rebound_under_resistance': 'pressure_reject',
    'weak_market_oversold_failed_repair': 'oversold_repair',
    'weak_tape_false_reclaim_high_volume': 'false_reclaim_support',
    'weak_market_high_pressure_failed_reclaim': 'false_reclaim_support',
}

VERDICT_MAP = {'CORRECT': True, 'WRONG': False, 'MISSED': False}


def migrate(dry_run=False):
    with open(PL_PATH, 'r', encoding='utf-8') as f:
        old = json.load(f)

    old_key_count = len([k for k, v in old.items() if isinstance(v, dict)])

    if MIGRATED_MARKER in old:
        print('⚠️ 已检测到迁移标记，数据已为 V8.1 格式。如需重跑请先恢复备份。')
        return

    if not dry_run:
        backup = PL_PATH.with_suffix(f'.json.bak.pre_migrate_{int(datetime.now().timestamp())}')
        shutil.copy2(PL_PATH, backup)
        print(f'✅ 备份: {backup}')

    new_lib = {}
    unmapped = {}
    old_total_calls = 0
    new_total_calls = 0
    skipped_lucky = 0

    for old_key, old_data in old.items():
        if not isinstance(old_data, dict):
            continue

        new_key = MIGRATION_MAP.get(old_key)
        if not new_key:
            unmapped[old_key] = old_data
            continue

        if new_key not in new_lib:
            new_lib[new_key] = {
                'description': '',
                'total_calls': 0,
                'success_calls': 0,
                'win_rate': 0.0,
                'last_updated': '',
                'examples': [],
            }

        t = new_lib[new_key]

        for ex in old_data.get('examples', []):
            raw_verdict = str(ex.get('result', 'UNKNOWN')).upper()
            if raw_verdict not in VERDICT_MAP:
                skipped_lucky += 1
                continue
            is_success = VERDICT_MAP[raw_verdict]
            old_total_calls += 1
            t['total_calls'] += 1
            if is_success:
                t['success_calls'] += 1
            t['examples'].append({
                'date': ex.get('date', ''),
                'code': ex.get('code', ''),
                'action': ex.get('action', ''),
                'raw_verdict': raw_verdict,
                'is_success': is_success,
            })

        if str(old_data.get('last_updated', '')) > str(t['last_updated']):
            t['last_updated'] = old_data.get('last_updated', '')

    try:
        from self_reflection import PATTERN_TAXONOMY
        for k in new_lib:
            if k in PATTERN_TAXONOMY:
                new_lib[k]['description'] = PATTERN_TAXONOMY[k]
    except Exception:
        pass

    for entry in new_lib.values():
        new_total_calls += entry['total_calls']
        if entry['total_calls'] > 0:
            entry['win_rate'] = round(entry['success_calls'] / entry['total_calls'], 3)
        entry['examples'] = entry['examples'][-10:]
        if entry['total_calls'] >= 5:
            entry['verdict'] = (
                'AVOID' if entry['win_rate'] < 0.3
                else 'TRUST' if entry['win_rate'] > 0.7
                else 'NEUTRAL'
            )

    mode = 'DRY-RUN' if dry_run else 'LIVE'
    print('\n' + '=' * 50)
    print(f'📊 迁移报告 [{mode}]')
    print('=' * 50)
    print(f'旧 key 总数: {len(old)}')
    print(f'新枚举 key 数: {len(new_lib)}')
    print(f'未映射 key 数: {len(unmapped)}')
    unmapped_rate = (len(unmapped) / old_key_count) if old_key_count else 0.0
    print(f'未映射占比: {unmapped_rate:.1%}')
    print(f'LUCKY/UNKNOWN 跳过: {skipped_lucky} 条')
    print(f"样本量守恒: old(重算)={old_total_calls} → new={new_total_calls} {'✅' if old_total_calls == new_total_calls else '❌ 不一致!'}")
    print()

    effective = 0
    for k, v in sorted(new_lib.items(), key=lambda x: -x[1]['total_calls']):
        vd = v.get('verdict', '-')
        print(f"  {k}: {v['total_calls']}x wr={v['win_rate']} verdict={vd}")
        if v['total_calls'] >= 3:
            effective += 1
    print(f'\n有效 key (>=3次): {effective}/{len(new_lib)}')

    if unmapped:
        print(f'\n未映射 keys ({len(unmapped)}):')
        for uk in unmapped:
            print(f'  - {uk}')

    if dry_run:
        print('\n🔍 DRY-RUN 模式，未写盘。确认无误后去掉 --dry-run 执行。')
        return

    if unmapped_rate > 0.10:
        print(f'\n❌ unmapped_rate={unmapped_rate:.1%} > 10%，禁止正式迁移，请先补全映射')
        sys.exit(2)

    new_lib[MIGRATED_MARKER] = {
        'migrated_at': datetime.now().isoformat(),
        'version': 'v8.1',
        'stats_source': 'examples_rebuilt',
    }
    with open(PL_PATH, 'w', encoding='utf-8') as f:
        json.dump(new_lib, f, ensure_ascii=False, indent=2)

    if unmapped:
        unmapped_path = DATA_DIR / 'unmapped_keys.json'
        with open(unmapped_path, 'w', encoding='utf-8') as f:
            json.dump(unmapped, f, ensure_ascii=False, indent=2)
        print(f'\n📄 未映射 key 已保存: {unmapped_path}')

    print('\n✅ 迁移完成！')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='V8.1 pattern_library 迁移')
    parser.add_argument('--dry-run', action='store_true', help='预览迁移结果不写盘')
    args = parser.parse_args()
    migrate(dry_run=args.dry_run)
