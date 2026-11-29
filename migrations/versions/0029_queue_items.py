"""Add the durable bulk-work queue for corpus-scale ingestion.

Implements the claim/complete/fail protocol proven by the 2026-11-27/28
harvest campaign: item-granular lanes, priorities, attempt budgets with
terminal failure, and expiring claims. SQLite-backed, so queue memory is
O(active working set), not O(corpus size).
"""

from alembic import op
import sqlalchemy as sa


revision = "0029_queue_items"
down_revision = "0028_memory_generation_snapshots"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ensemble_queue_items",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("lane", sa.String(length=64), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("claim_token", sa.String(length=36), nullable=True),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("claim_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("result", sa.JSON(), nullable=True),
        sa.Column("fail_reason", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_ensemble_queue_claim",
        "ensemble_queue_items",
        ["lane", "state", "priority", "id"],
    )


def downgrade() -> None:
    op.drop_index("ix_ensemble_queue_claim", table_name="ensemble_queue_items")
    op.drop_table("ensemble_queue_items")
