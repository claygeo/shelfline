-- shelfline schema. Postgres 14+.

create table if not exists store (
    id    text primary key,
    chain text not null
);

-- The job table is the queue. One row per (store, kind, slot): scheduling the
-- same slot twice is a no-op by construction, not by luck.
create table if not exists job (
    id           bigserial primary key,
    store_id     text not null references store (id),
    kind         text not null,
    slot         text not null,
    status       text not null default 'queued'
                 check (status in ('queued', 'claimed', 'done', 'failed')),
    due_at       timestamptz not null default now(),
    attempts     int not null default 0,
    max_attempts int not null default 4,
    lease_owner  text,
    lease_until  timestamptz,
    outcome      text,
    last_error   text,
    unique (store_id, kind, slot)
);
create index if not exists job_claimable on job (due_at) where status in ('queued', 'claimed');
create index if not exists job_slot_status on job (slot, status);

-- A run is one attempt to read a store. Written once, never edited.
create table if not exists run (
    id         bigserial primary key,
    store_id   text not null references store (id),
    job_id     bigint not null references job (id),
    status     text not null check (status in ('published', 'rejected')),
    reason     text,
    item_count int not null,
    created_at timestamptz not null default now()
);
create index if not exists run_store on run (store_id, id desc);
create index if not exists run_job on run (job_id);

create table if not exists observation (
    run_id        bigint not null references run (id),
    sku           text not null,
    category      text not null,
    name          text not null,
    regular_cents bigint,
    price_cents   bigint,
    price_kind    text not null
                  check (price_kind in ('direct', 'conditional', 'reference_only', 'unresolved')),
    primary key (run_id, sku)
);

create table if not exists run_shape (
    run_id     bigint not null references run (id),
    category   text not null,
    item_count bigint not null,
    primary key (run_id, category)
);

-- What readers see: each store's latest published run. Moving this pointer is
-- the only way new prices become visible, and it moves in the same
-- transaction that writes the run.
create table if not exists store_head (
    store_id text primary key references store (id),
    run_id   bigint not null references run (id),
    moved_at timestamptz not null default now()
);

-- Snapshots are immutable. Enforced in the database, not by convention.
create or replace function shelfline_immutable() returns trigger language plpgsql as $$
begin
    raise exception '% rows are immutable', tg_table_name;
end $$;

drop trigger if exists observation_immutable on observation;
create trigger observation_immutable before update or delete on observation
    for each row execute function shelfline_immutable();

drop trigger if exists run_immutable on run;
create trigger run_immutable before update or delete on run
    for each row execute function shelfline_immutable();

drop trigger if exists run_shape_immutable on run_shape;
create trigger run_shape_immutable before update or delete on run_shape
    for each row execute function shelfline_immutable();

-- Row triggers don't fire on TRUNCATE; statement triggers do.
drop trigger if exists observation_no_truncate on observation;
create trigger observation_no_truncate before truncate on observation
    for each statement execute function shelfline_immutable();
drop trigger if exists run_no_truncate on run;
create trigger run_no_truncate before truncate on run
    for each statement execute function shelfline_immutable();
drop trigger if exists run_shape_no_truncate on run_shape;
create trigger run_shape_no_truncate before truncate on run_shape
    for each statement execute function shelfline_immutable();

create or replace view current_price as
select h.store_id, o.sku, o.category, o.name, o.regular_cents, o.price_cents, o.price_kind, h.run_id
from store_head h
join observation o on o.run_id = h.run_id;
