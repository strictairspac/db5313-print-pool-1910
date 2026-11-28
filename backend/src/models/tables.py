from sqlalchemy import (JSON, Boolean, Column, ForeignKey, Integer, MetaData,
                        String, Table, Text, UniqueConstraint)

schema = MetaData()
users = Table('accounts', schema,
    Column('id', Integer, primary_key=True),
    Column('username', String(40), nullable=False, unique=True),
    Column('password_hash', String(200), nullable=False),
    Column('role', String(20), nullable=False))
cases = Table('business_cases', schema,
    Column('id', Integer, primary_key=True),
    Column('slug', String(64), nullable=False, unique=True),
    Column('title', String(120), nullable=False),
    Column('payload', JSON, nullable=False),
    Column('author', String(40), nullable=False),
    Column('created_at', String(32), nullable=False))
runs = Table('business_runs', schema,
    Column('id', Integer, primary_key=True),
    Column('case_id', ForeignKey('business_cases.id'), nullable=False, index=True),
    Column('status', String(20), nullable=False, index=True),
    Column('owner', String(40), nullable=False),
    Column('attempt_token', String(36)),
    Column('started_at', String(32)),
    Column('finished_at', String(32)),
    Column('created_at', String(32), nullable=False),
    Column('error', Text))
evidence = Table('business_evidence', schema,
    Column('id', Integer, primary_key=True),
    Column('run_id', ForeignKey('business_runs.id'), nullable=False, unique=True),
    Column('report', JSON, nullable=False),
    Column('digest', String(64), nullable=False),
    Column('reviewer', String(40)),
    Column('review_note', String(500)),
    Column('reviewed_at', String(32)))
audit = Table('audit_events', schema,
    Column('id', Integer, primary_key=True),
    Column('actor', String(40), nullable=False),
    Column('action', String(32), nullable=False),
    Column('reference', String(50), nullable=False),
    Column('created_at', String(32), nullable=False))
# 班结对账开查标记：高水位线（high_water_run_id）冻结开查时已办结的最大单号，
# 之后才办结的单即便业务单号更小也不进本批，留待下次开查。
reconciliation_scans = Table('reconciliation_scans', schema,
    Column('id', Integer, primary_key=True),
    Column('token', String(40), nullable=False, unique=True),
    Column('page_size', Integer, nullable=False),
    Column('opened_at', String(32), nullable=False),
    # 开查时已办结（complete）的最大 run id；没有任何办结单时为 0。
    Column('high_water_run_id', Integer, nullable=False),
    Column('finished', Boolean, nullable=False, default=False),
    Column('created_by', String(40), nullable=False),
    Column('created_at', String(32), nullable=False))
# 每页游标与已固化结果的元数据。同一页重试时直接回放固化内容，不重新取数。
reconciliation_scan_pages = Table('reconciliation_scan_pages', schema,
    Column('id', Integer, primary_key=True),
    Column('scan_id', ForeignKey('reconciliation_scans.id'), nullable=False, index=True),
    Column('page_no', Integer, nullable=False),
    # 本页的起始游标（上一页末单号；首页为 0）。同一开查下每个游标只对应一页，
    # 因此同一游标重试可精确回放，且不会与上一页的 last_run_id 冲突。
    Column('from_cursor', Integer, nullable=False),
    Column('last_run_id', Integer, nullable=False),
    Column('final', Boolean, nullable=False, default=False),
    Column('items', JSON, nullable=False),
    Column('created_at', String(32), nullable=False),
    UniqueConstraint('scan_id', 'from_cursor', name='uq_scan_cursor'))
