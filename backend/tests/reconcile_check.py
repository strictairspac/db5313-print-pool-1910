"""班结对账分页开查的隔离验证（SQLite 内存库，不依赖 Postgres/Redis）。

运行：PYTHONPATH=/workspace/backend python tests/reconcile_check.py
"""
import os
import sys

os.environ.setdefault('AUTH_KEY', 'test-key')
os.environ.setdefault('DB_DRIVER', 'postgresql+psycopg')
os.environ.setdefault('REDIS_URL', 'redis://localhost:6399/0')

from sqlalchemy import create_engine, func, select  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from fastapi import HTTPException  # noqa: E402

import src.config.settings as settings  # noqa: E402
import src.services.workflow as workflow  # noqa: E402
import src.services.reconcile as rec  # noqa: E402
from src.constants.workflow import Status  # noqa: E402
from src.models.tables import (cases, evidence, reconciliation_scan_pages,  # noqa: E402
                               reconciliation_scans, runs, schema)

ENGINE = create_engine(
    'sqlite:///:memory:',
    connect_args={'check_same_thread': False},
    poolclass=StaticPool,
)
# 不连 Postgres/Redis：用内存库替换模块级引擎，并屏蔽缓存唤醒。
settings.engine = ENGINE
settings.cache = type('DummyCache', (), {'ping': lambda self: None,
                                         'lpush': lambda *a, **k: 0,
                                         'ltrim': lambda *a, **k: None,
                                         'brpop': lambda *a, **k: None})()
workflow.engine = ENGINE
rec.engine = ENGINE
schema.create_all(ENGINE)

PASSED = []


def check(name, condition):
    assert condition, f'失败：{name}'
    PASSED.append(name)


def seed_base():
    with ENGINE.begin() as conn:
        conn.execute(cases.insert().values(
            slug='c1', title='样例', payload={}, author='operator', created_at='2026-11-21T09:00:00+00:00'))
        # 5 个已办结单（run 1..5），run 6 仍在排队（应被排除）。
        for rid in range(1, 7):
            conn.execute(runs.insert().values(
                id=rid, case_id=1,
                status=Status.COMPLETE if rid <= 5 else Status.QUEUED,
                owner='operator', created_at='2026-11-21T09:00:00+00:00',
                started_at='2026-11-21T09:00:00+00:00',
                finished_at=f'2026-11-21T09:0{rid}:00+00:00' if rid <= 5 else None))
        # run1 的凭证在开查前已签署；其余开查时未签署。
        for rid in range(1, 6):
            conn.execute(evidence.insert().values(
                run_id=rid, report={'summary': f'run-{rid}'}, digest=f'd{rid}',
                reviewer='reviewer' if rid == 1 else None,
                reviewed_at='2025-12-31T00:00:00+00:00' if rid == 1 else None))


def page_count(scan_id):
    with ENGINE.connect() as conn:
        return conn.execute(select(func.count()).select_from(reconciliation_scan_pages)
                            .where(reconciliation_scan_pages.c.scan_id == scan_id)).scalar_one()


def main():
    seed_base()

    # 用固定开查时刻，确保「开查后才签署」的时间晚于 opened_at。
    open_time = '2026-01-01T00:00:00+00:00'
    real_clock = rec.utc_time
    rec.utc_time = lambda *a, **k: open_time
    try:
        # 1) 开查：只取第一页，高水位线=5，不预存整批。
        first = rec.open_scan(2, 'operator')
    finally:
        rec.utc_time = real_clock
    scan_id = None
    with ENGINE.connect() as conn:
        scan_id = conn.execute(select(reconciliation_scans.c.id)
                               .where(reconciliation_scans.c.token == first['scan_token'])
                               ).scalar_one()
    check('开查时刻被冻结', first['opened_at'] == open_time)
    check('首查只读一页', len(first['items']) == 2 and first['page_no'] == 1)
    check('按单号递增', [i['run_id'] for i in first['items']] == [1, 2])
    check('首查非末页', first['final'] is False and first['next_cursor'] == 2)
    check('高水位线冻结为5', first['high_water_run_id'] == 5)
    check('未预存整批（仅1页）', page_count(scan_id) == 1)
    check('开查前已签署为True', first['items'][0]['signed'] is True)
    check('开查时未签署为False', first['items'][1]['signed'] is False)

    # 2) 翻页期间发生并发签署 + 新单办结（新单 id=7，自动大于高水位线）。
    with ENGINE.begin() as conn:
        conn.execute(evidence.update().where(evidence.c.run_id == 3)
                     .values(reviewer='reviewer', reviewed_at='2026-06-01T00:00:00+00:00'))
        conn.execute(runs.insert().values(
            id=7, case_id=1, status=Status.COMPLETE, owner='operator',
            created_at='2026-11-22T00:00:00+00:00', started_at='2026-11-22T00:00:00+00:00',
            finished_at='2026-11-22T00:00:00+00:00'))
        conn.execute(evidence.insert().values(run_id=7, report={}, digest='d7'))

    # 3) 第二页：并发签署不改变开查快照（run3 仍 False）；新办结的 run7 不进本批。
    second = rec.fetch_page(first['scan_token'], 2, 'operator')
    check('第二页单号递增', [i['run_id'] for i in second['items']] == [3, 4])
    check('并发签署不影响快照', second['items'][0]['signed'] is False)
    check('快照不记录新签署人', second['items'][0]['snapshot_reviewer'] is None)
    check('新办结单不进本批', all(i['run_id'] != 7 for i in second['items']))

    # 4) 重试同一游标：回放固化的同一页，内容不改换、不新增页。
    retry = rec.fetch_page(first['scan_token'], 2, 'operator')
    check('重试内容一致', retry['items'] == second['items'] and retry['page_no'] == 2)
    check('重试不产生重复页', page_count(scan_id) == 2)

    # 5) 末页：只剩 run5，标明查完。
    last = rec.fetch_page(first['scan_token'], 4, 'operator')
    check('末页仅剩余单', [i['run_id'] for i in last['items']] == [5])
    check('末页标明查完', last['final'] is True and last['next_cursor'] is None)
    check('排队单被排除', all(i['run_id'] != 6 for i in last['items']))
    check('全程仅按需落3页', page_count(scan_id) == 3)

    # 6) 末页游标可安全重放；再向后则 409。
    replay_last = rec.fetch_page(first['scan_token'], 4, 'operator')
    check('末页可重放', replay_last['items'] == last['items'])
    try:
        rec.fetch_page(first['scan_token'], 5, 'operator')
        raise AssertionError('失败：越界翻页应返回 409')
    except HTTPException as exc:
        check('查完后翻页返回409', exc.status_code == 409)

    # 7) 下次开查：把开查后办结的 run7 纳入；run3 的签署此刻已可见；run6 仍排除。
    second_scan = rec.open_scan(2, 'operator')
    all_ids = []
    cursor = 0
    seen_signed_run3 = False
    while True:
        page = second_scan if cursor == 0 else rec.fetch_page(second_scan['scan_token'], cursor, 'operator')
        all_ids.extend(i['run_id'] for i in page['items'])
        seen_signed_run3 |= any(i['run_id'] == 3 and i['signed'] for i in page['items'])
        if page['final']:
            break
        cursor = page['next_cursor']
    check('下次开查纳入新办结单', 7 in all_ids)
    check('下次开查仍排除排队单', 6 not in all_ids)
    check('本批单号全集为1..5与7', sorted(all_ids) == [1, 2, 3, 4, 5, 7])
    check('新批次可见并发签署', seen_signed_run3)

    # 8) 空结果：没有办结单时首查即末页、空列表。
    empty_engine = create_engine('sqlite:///:memory:', connect_args={'check_same_thread': False},
                                 poolclass=StaticPool)
    schema.create_all(empty_engine)
    rec.engine = empty_engine
    empty = rec.open_scan(20, 'operator')
    check('空档案首查即末页', empty['final'] is True and empty['items'] == [])
    rec.engine = ENGINE

    print(f'\n通过 {len(PASSED)} 项断言：')
    for name in PASSED:
        print('  ✓', name)


if __name__ == '__main__':
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    main()
