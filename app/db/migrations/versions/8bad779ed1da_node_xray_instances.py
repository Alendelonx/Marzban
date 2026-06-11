"""node xray instances (multi-core data layer)

Adds:
- nodes.node_type        explicit transport type ("rest" | "rpyc"), replacing
                         the runtime raw-socket protocol probe in XRayNode.__new__
- node_xray_instances    one row per xray process; a node may run several, each
                         owning a disjoint set of inbound tags on its own API port

Existing single-core deployments keep working unchanged: they simply have one
implicit "default" instance owning every inbound (no row required until the
operator opts into multi-instance).

Revision ID: 8bad779ed1da
Revises: 2b231de97dc3
Create Date: 2026-06-11 17:25:00.000000

"""
from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision = '8bad779ed1da'
down_revision = '2b231de97dc3'
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table('nodes') as batch_op:
        batch_op.add_column(
            sa.Column('node_type', sa.String(length=8), nullable=False, server_default='rpyc')
        )

    op.create_table(
        'node_xray_instances',
        sa.Column('id', sa.Integer(), nullable=False),
        sa.Column('node_id', sa.Integer(), nullable=True),
        sa.Column('name', sa.String(length=64), nullable=False, server_default='default'),
        sa.Column('api_port', sa.Integer(), nullable=False),
        sa.Column('inbound_tags', sa.JSON(), nullable=False),
        sa.Column('status', sa.Enum('connecting', 'connected', 'error', 'disabled', name='nodestatus', create_type=False), nullable=False),
        sa.Column('created_at', sa.DateTime(), nullable=True),
        sa.ForeignKeyConstraint(['node_id'], ['nodes.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('node_id', 'name'),
        sa.UniqueConstraint('node_id', 'api_port'),
    )
    with op.batch_alter_table('node_xray_instances') as batch_op:
        batch_op.create_index('ix_node_xray_instances_node_id', ['node_id'])


def downgrade() -> None:
    with op.batch_alter_table('node_xray_instances') as batch_op:
        batch_op.drop_index('ix_node_xray_instances_node_id')
    op.drop_table('node_xray_instances')

    with op.batch_alter_table('nodes') as batch_op:
        batch_op.drop_column('node_type')
