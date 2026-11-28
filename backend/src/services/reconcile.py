import uuid

from fastapi import HTTPException
from sqlalchemy import case, func, select
from sqlalchemy.exc import IntegrityError

from src.config.settings import engine
from src.constants.workflow import Status
from src.models.tables import (evidence, reconciliation_scan_pages,
                               reconciliation_scans, runs)
from src.services.workflow import log
from src.utils.time import utc_time

# 开查快照里每个办结单（business_runs.complete）及其凭证的一行。
# 签署状态按「开查时刻」计算：reviewed_at 非空且早于 opened_at 才算已签署，
# 这样并发签署照常写库，但本次开查各页始终反映开查瞬间的状态。
_SIGNED_CONDITION = evidence.c.reviewed_at.is_not(None) \
    & (evidence.c.reviewed_at < reconciliation_scans.c.opened_at)
_PAGE_COLUMNS = (
    runs.c.id.label('run_id'),
    runs.c.case_id,
    runs.c.finished_at.label('completed_at'),
    evidence.c.id.label('evidence_id'),
    evidence.c.digest,
    case((_SIGNED_CONDITION, True), else_=False).label('signed_at_open'),
    case((_SIGNED_CONDITION, evidence.c.reviewer), else_=None)
    .label('snapshot_reviewer'),
)


def _page_query(scan):
    """构造某一开查在给定游标之后的一页（按单号递增，受高水位线约束）。"""
    return (select(*_PAGE_COLUMNS)
            .select_from(runs.join(evidence, evidence.c.run_id == runs.c.id)
                         .join(reconciliation_scans,
                               reconciliation_scans.c.id == scan['id']))
            .where(runs.c.status == Status.COMPLETE,
                   runs.c.id <= scan['high_water_run_id'],
                   runs.c.id > scan['_cursor'])
            .order_by(runs.c.id)
            .limit(scan['page_size']))


def _serialize(row):
    return {
        'run_id': row.run_id,
        'case_id': row.case_id,
        'completed_at': row.completed_at,
        'evidence_id': row.evidence_id,
        'digest': row.digest,
        # 开查瞬间的签署状态；并发签署不影响本批各页。
        'signed': bool(row.signed_at_open),
        'snapshot_reviewer': row.snapshot_reviewer,
    }


def open_scan(page_size, actor):
    """开查：冻结高水位线，只读取第一页，不预存整批凭证。"""
    opened_at = utc_time()
    with engine.begin() as conn:
        # 高水位线取开查时已办结（complete）的最大单号。run id 严格单调、
        # 与办结顺序一致，避免秒级时间字符串的同秒竞态。
        high_water = conn.execute(
            select(func.coalesce(func.max(runs.c.id), 0))
            .where(runs.c.status == Status.COMPLETE)).scalar_one()
        scan_id = conn.execute(reconciliation_scans.insert().values(
            token=uuid.uuid4().hex, page_size=page_size, opened_at=opened_at,
            high_water_run_id=high_water, finished=False,
            created_by=actor, created_at=utc_time())).inserted_primary_key[0]
        log(conn, actor, 'reconcile_open', scan_id)
        scan = dict(conn.execute(
            select(reconciliation_scans).where(reconciliation_scans.c.id == scan_id))
            .mappings().one())
        first = _read_and_persist(conn, scan, cursor=0, page_no=1, actor=actor)
    return _envelope(scan, first)


def fetch_page(token, cursor, actor):
    """取下一页；同一游标重试时回放已固化的那一页，内容绝不改换。"""
    with engine.begin() as conn:
        scan = conn.execute(
            select(reconciliation_scans).where(reconciliation_scans.c.token == token)
        ).mappings().first()
        if scan is None:
            raise HTTPException(404, '对账开查标记不存在或已失效')
        scan = dict(scan)
        if cursor is None or cursor < 0 or cursor > scan['high_water_run_id']:
            raise HTTPException(422, '分页游标无效')

        existing = conn.execute(
            select(reconciliation_scan_pages)
            .where(reconciliation_scan_pages.c.scan_id == scan['id'],
                   reconciliation_scan_pages.c.from_cursor == cursor)
        ).mappings().first()
        if existing is not None:
            # 服务重启或网络重试：原标记仍在，返回当初固化的同一页。
            return _envelope(scan, dict(existing))
        # 该游标没有固化过页面，却已到达末页游标之后：本次开查已查完。
        if scan['finished']:
            raise HTTPException(409, '本次对账已查完，没有下一页')
        try:
            # 用保存点兜住并发翻同一页时的唯一约束冲突，转为回放已固化页。
            with conn.begin_nested():
                page = _read_and_persist(conn, scan, cursor=cursor,
                                         page_no=_next_page_no(conn, scan['id']),
                                         actor=actor)
        except IntegrityError:
            page = dict(conn.execute(
                select(reconciliation_scan_pages)
                .where(reconciliation_scan_pages.c.scan_id == scan['id'],
                       reconciliation_scan_pages.c.from_cursor == cursor)
            ).mappings().one())
    return _envelope(scan, page)


def _read_and_persist(conn, scan, cursor, page_no, actor):
    scan['_cursor'] = cursor
    rows = conn.execute(_page_query(scan)).all()
    items = [_serialize(row) for row in rows]
    last_run_id = rows[-1].run_id if rows else cursor
    final = last_run_id >= scan['high_water_run_id']
    page_id = conn.execute(reconciliation_scan_pages.insert().values(
        scan_id=scan['id'], page_no=page_no, from_cursor=cursor,
        last_run_id=last_run_id,
        final=final, items=items, created_at=utc_time())).inserted_primary_key[0]
    if final:
        conn.execute(reconciliation_scans.update()
                     .where(reconciliation_scans.c.id == scan['id'])
                     .values(finished=True))
    log(conn, actor, 'reconcile_page', f'{scan["id"]}:{page_no}')
    return dict(conn.execute(
        select(reconciliation_scan_pages)
        .where(reconciliation_scan_pages.c.id == page_id)).mappings().one())


def _next_page_no(conn, scan_id):
    return (conn.execute(
        select(func.coalesce(func.max(reconciliation_scan_pages.c.page_no), 0))
        .where(reconciliation_scan_pages.c.scan_id == scan_id)).scalar_one()) + 1


def _envelope(scan, page):
    return {
        'scan_token': scan['token'],
        'page_no': page['page_no'],
        'page_size': scan['page_size'],
        'opened_at': scan['opened_at'],
        'high_water_run_id': scan['high_water_run_id'],
        'next_cursor': None if page['final'] else page['last_run_id'],
        'final': page['final'],
        'finished': page['final'],
        'items': page['items'],
    }
