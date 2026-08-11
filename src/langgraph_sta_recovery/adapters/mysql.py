"""SQLAlchemy implementation for read queries and guarded repair transactions."""

import json
from datetime import datetime

from sqlalchemy import Engine, bindparam, create_engine, text
from sqlalchemy.engine import Connection, RowMapping

from langgraph_sta_recovery.schemas import (
    BoxMatchingProgress,
    BoxSnapshot,
    DeliveryProgress,
    MatchingStatus,
    OldStaContext,
    PickingDetailSnapshot,
    ProductSnapshot,
    ProgressStatus,
    RemovalRepairPlan,
    RepairExecutionResult,
    RepairSnapshot,
    RepairStatus,
    UploadProgress,
)
from langgraph_sta_recovery.snapshot import calculate_snapshot_hash


class RepositoryError(RuntimeError):
    """Base exception for deterministic repository failures."""


class DataNotFoundError(RepositoryError):
    pass


class AmbiguousStaError(RepositoryError):
    pass


class MissingTargetSkuError(RepositoryError):
    pass


class DatabaseWritesDisabled(RepositoryError):
    pass


class StaleSnapshotError(RepositoryError):
    pass


class DataConflictError(RepositoryError):
    pass


def _product(row: RowMapping) -> ProductSnapshot:
    return ProductSnapshot(
        id=row["id"],
        sku=row["sku"],
        inbound_plan_id=row["inbound_plan_id"],
        inbound_plan_name=row["inbound_plan_name"],
        packing_group_id=row["packing_group_id"],
        shipment_plan_quantity=row["shipment_plan_quantity"],
        sid=row["sid"],
    )


def _detail(row: RowMapping) -> PickingDetailSnapshot:
    return PickingDetailSnapshot(
        id=row["id"],
        shipments_plan_product_id=row["shipments_plan_product_id"],
        wave_picking_no=row["wave_picking_no"],
        picking_list_no=row["picking_list_no"],
        picking_box_no=row["picking_box_no"],
        serial_number=row["serial_number"],
        total_number=row["total_number"],
    )


def _box(row: RowMapping) -> BoxSnapshot:
    return BoxSnapshot(
        id=row["id"],
        wave_picking_no=row["wave_picking_no"],
        picking_list_no=row["picking_list_no"],
        picking_box_no=row["picking_box_no"],
        serial_number=row["serial_number"],
        fba_shipment_id=row["fba_shipment_id"],
        fba_box_id=row["fba_box_id"],
        fba_box_packing_id=row["fba_box_packing_id"],
        fba_shipment_box_no=row["fba_shipment_box_no"],
        local_box_id=row["local_box_id"],
        update_weight_flag=row["update_weight_flag"] or 0,
    )


class SqlAlchemyStaRepository:
    """Real database adapter.

    The database selected by ``MYSQL_URL`` is the tenant boundary. ``tenant_id``
    is deliberately never interpolated into SQL identifiers.
    """

    def __init__(self, *, engine: Engine, allow_database_writes: bool) -> None:
        self.engine = engine
        self.allow_database_writes = allow_database_writes

    @classmethod
    def from_url(cls, mysql_url: str, *, allow_database_writes: bool) -> "SqlAlchemyStaRepository":
        return cls(
            engine=create_engine(mysql_url, pool_pre_ping=True),
            allow_database_writes=allow_database_writes,
        )

    def load_old_sta_context(self, *, tenant_id: str, old_sta_name: str) -> OldStaContext:
        del tenant_id
        sql = text(
            """
            SELECT DISTINCT
                w.id AS wave_id,
                w.wave_picking_no,
                w.inbound_plan_id,
                p.inbound_plan_name,
                p.sid,
                w.sta_rule_compliant,
                w.task_id,
                w.upload
            FROM sta_wave w
            INNER JOIN sta_shipments_plan_product p
                ON p.inbound_plan_id = w.inbound_plan_id
            WHERE p.inbound_plan_name = :old_sta_name
              AND p.is_delete = 0
              AND w.is_delete = 0
            """
        )
        with self.engine.connect() as connection:
            rows = connection.execute(sql, {"old_sta_name": old_sta_name}).mappings().all()
        if not rows:
            raise DataNotFoundError(f"Old STA not found: {old_sta_name}")
        if len(rows) != 1:
            raise AmbiguousStaError(f"Old STA resolved to {len(rows)} waves: {old_sta_name}")
        return self._old_sta_from_row(rows[0])

    def load_repair_snapshot(
        self,
        *,
        tenant_id: str,
        inbound_plan_id: str,
        target_skus: tuple[str, ...],
    ) -> RepairSnapshot:
        del tenant_id
        with self.engine.connect() as connection:
            return self._load_repair_snapshot(connection, inbound_plan_id, target_skus)

    def _load_repair_snapshot(
        self,
        connection: Connection,
        inbound_plan_id: str,
        target_skus: tuple[str, ...],
    ) -> RepairSnapshot:
        context_rows = (
            connection.execute(
                text(
                    """
                SELECT DISTINCT
                    w.id AS wave_id,
                    w.wave_picking_no,
                    w.inbound_plan_id,
                    p.inbound_plan_name,
                    p.sid,
                    w.sta_rule_compliant,
                    w.task_id,
                    w.upload
                FROM sta_wave w
                INNER JOIN sta_shipments_plan_product p
                    ON p.inbound_plan_id = w.inbound_plan_id
                WHERE w.inbound_plan_id = :inbound_plan_id
                  AND p.is_delete = 0
                  AND w.is_delete = 0
                """
                ),
                {"inbound_plan_id": inbound_plan_id},
            )
            .mappings()
            .all()
        )
        if not context_rows:
            raise DataNotFoundError(f"STA context not found: {inbound_plan_id}")
        if len(context_rows) != 1:
            raise AmbiguousStaError(f"STA maps to {len(context_rows)} waves: {inbound_plan_id}")
        old_sta = self._old_sta_from_row(context_rows[0])

        product_rows = (
            connection.execute(
                text(
                    """
                SELECT id, sku, inbound_plan_id, inbound_plan_name, packing_group_id,
                       shipment_plan_quantity, sid
                FROM sta_shipments_plan_product
                WHERE inbound_plan_id = :inbound_plan_id
                  AND is_delete = 0
                ORDER BY id
                """
                ),
                {"inbound_plan_id": inbound_plan_id},
            )
            .mappings()
            .all()
        )
        products = tuple(_product(row) for row in product_rows)
        targets = frozenset(target_skus)
        target_products = tuple(product for product in products if product.sku in targets)
        found_skus = {product.sku for product in target_products}
        missing_skus = sorted(targets - found_skus)
        if missing_skus:
            raise MissingTargetSkuError(f"Target SKUs not found: {', '.join(missing_skus)}")

        detail_rows = (
            connection.execute(
                text(
                    """
                SELECT id, shipments_plan_product_id, wave_picking_no, picking_list_no,
                       picking_box_no, serial_number, total_number
                FROM sta_picking_detail
                WHERE wave_picking_no = :wave_picking_no
                ORDER BY id
                """
                ),
                {"wave_picking_no": old_sta.wave_picking_no},
            )
            .mappings()
            .all()
        )
        all_details = tuple(_detail(row) for row in detail_rows)
        target_product_ids = {product.id for product in target_products}
        target_details = tuple(
            detail
            for detail in all_details
            if detail.shipments_plan_product_id in target_product_ids
        )

        box_rows = (
            connection.execute(
                text(
                    """
                SELECT id, wave_picking_no, picking_list_no, picking_box_no, serial_number,
                       fba_shipment_id, fba_box_id, fba_box_packing_id,
                       fba_shipment_box_no, local_box_id, update_weight_flag
                FROM sta_picking_box
                WHERE wave_picking_no = :wave_picking_no
                ORDER BY id
                """
                ),
                {"wave_picking_no": old_sta.wave_picking_no},
            )
            .mappings()
            .all()
        )
        boxes = tuple(_box(row) for row in box_rows)
        target_detail_ids = {detail.id for detail in target_details}
        affected_keys = {(detail.picking_box_no, detail.serial_number) for detail in target_details}
        remaining_keys = {
            (detail.picking_box_no, detail.serial_number)
            for detail in all_details
            if detail.id not in target_detail_ids
        }
        empty_box_ids = tuple(
            box.id
            for box in boxes
            if (box.picking_box_no, box.serial_number) in affected_keys
            and (box.picking_box_no, box.serial_number) not in remaining_keys
        )
        return RepairSnapshot(
            old_sta=old_sta,
            products=products,
            target_products=target_products,
            target_details=target_details,
            boxes=boxes,
            empty_box_ids=empty_box_ids,
        )

    def load_upload_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_inbound_plan_id: str,
        baseline_task_id: str | None,
    ) -> UploadProgress:
        del tenant_id, new_inbound_plan_id
        with self.engine.connect() as connection:
            row = (
                connection.execute(
                    text(
                        """
                    SELECT task_id, error_msg
                    FROM sta_wave
                    WHERE wave_picking_no = :wave_picking_no AND is_delete = 0
                    """
                    ),
                    {"wave_picking_no": wave_picking_no},
                )
                .mappings()
                .one_or_none()
            )
        if row is None:
            raise DataNotFoundError(f"Wave not found: {wave_picking_no}")
        error = str(row["error_msg"] or "").strip()
        task_id = row["task_id"]
        if error.lower() in {"success", "succeeded", "completed"}:
            return UploadProgress(status=ProgressStatus.SUCCEEDED, task_id=task_id)
        if error:
            return UploadProgress(
                status=ProgressStatus.FAILED,
                task_id=task_id,
                error=error,
            )
        del baseline_task_id
        return UploadProgress(status=ProgressStatus.PENDING, task_id=task_id)

    def load_box_matching_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_shipment_ids: frozenset[str],
    ) -> BoxMatchingProgress:
        del tenant_id
        boxes = self._load_valid_boxes(wave_picking_no)
        invalid_ids = tuple(
            box.id
            for box in boxes
            if box.fba_shipment_id not in new_shipment_ids
            or not box.fba_box_id
            or not box.fba_box_packing_id
            or not box.fba_shipment_box_no
            or not box.local_box_id
        )
        expected = len(boxes)
        matched = expected - len(invalid_ids)
        status = (
            MatchingStatus.MATCHED
            if expected > 0 and matched == expected
            else MatchingStatus.PENDING
        )
        return BoxMatchingProgress(
            status=status,
            expected_count=expected,
            matched_count=matched,
            new_shipment_ids=new_shipment_ids,
            invalid_box_ids=invalid_ids,
        )

    def load_delivery_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_shipment_ids: frozenset[str],
        delivery_triggered_at: datetime,
    ) -> DeliveryProgress:
        del tenant_id, delivery_triggered_at
        boxes = self._load_valid_boxes(wave_picking_no)
        failed_ids = tuple(
            box.id
            for box in boxes
            if box.fba_shipment_id not in new_shipment_ids or box.update_weight_flag != 1
        )
        expected = len(boxes)
        completed = expected - len(failed_ids)
        status = (
            ProgressStatus.SUCCEEDED
            if expected > 0 and completed == expected
            else ProgressStatus.PENDING
        )
        return DeliveryProgress(
            status=status,
            expected_count=expected,
            completed_count=completed,
            failed_box_ids=failed_ids,
        )

    def _load_valid_boxes(self, wave_picking_no: str) -> tuple[BoxSnapshot, ...]:
        with self.engine.connect() as connection:
            rows = (
                connection.execute(
                    text(
                        """
                    SELECT id, wave_picking_no, picking_list_no, picking_box_no, serial_number,
                           fba_shipment_id, fba_box_id, fba_box_packing_id,
                           fba_shipment_box_no, local_box_id, update_weight_flag
                    FROM sta_picking_box
                    WHERE wave_picking_no = :wave_picking_no
                      AND serial_number != 0
                    ORDER BY id
                    """
                    ),
                    {"wave_picking_no": wave_picking_no},
                )
                .mappings()
                .all()
            )
        return tuple(_box(row) for row in rows)

    def execute_remove_skus(
        self,
        *,
        tenant_id: str,
        plan: RemovalRepairPlan,
        approved_snapshot_hash: str,
        idempotency_key: str,
    ) -> RepairExecutionResult:
        del tenant_id
        if not self.allow_database_writes:
            raise DatabaseWritesDisabled(
                "Database writes are disabled; review the plan before enabling them"
            )
        with self.engine.begin() as connection:
            existing = connection.execute(
                text(
                    """
                    SELECT result_json
                    FROM langgraph_sta_recovery_execution
                    WHERE idempotency_key = :idempotency_key
                    """
                ),
                {"idempotency_key": idempotency_key},
            ).scalar_one_or_none()
            if existing is not None:
                payload = json.loads(existing) if isinstance(existing, str) else existing
                return RepairExecutionResult.model_validate(payload)

            self._lock_plan_rows(connection, plan)
            current = self._load_repair_snapshot(
                connection,
                plan.old_sta.inbound_plan_id,
                plan.target_skus,
            )
            current_hash = calculate_snapshot_hash(current, plan.new_sta)
            if (
                approved_snapshot_hash != plan.snapshot_hash
                or current_hash != approved_snapshot_hash
            ):
                raise StaleSnapshotError("Business data changed after approval")

            wave_result = connection.execute(
                text(
                    """
                    UPDATE sta_wave
                    SET inbound_plan_id = :new_inbound_plan_id
                    WHERE id = :wave_id AND inbound_plan_id = :old_inbound_plan_id
                    """
                ),
                {
                    "new_inbound_plan_id": plan.new_sta.inbound_plan_id,
                    "wave_id": plan.old_sta.wave_id,
                    "old_inbound_plan_id": plan.old_sta.inbound_plan_id,
                },
            )
            if wave_result.rowcount != 1:
                raise DataConflictError("Wave was not updated exactly once")

            migrated_count = self._update_retained_products(connection, plan)
            deleted_detail_count = self._delete_ids(
                connection, "sta_picking_detail", plan.delete_detail_ids
            )
            deleted_product_count = self._delete_ids(
                connection, "sta_shipments_plan_product", plan.delete_product_ids
            )
            deleted_box_count = self._delete_ids(
                connection, "sta_picking_box", plan.delete_empty_box_ids
            )
            reset_box_count = self._reset_boxes(connection, plan.reset_box_ids)

            expected_counts = (
                ("details", deleted_detail_count, len(plan.delete_detail_ids)),
                ("products", deleted_product_count, len(plan.delete_product_ids)),
                ("empty boxes", deleted_box_count, len(plan.delete_empty_box_ids)),
                ("retained products", migrated_count, len(plan.retained_product_ids)),
                ("retained boxes", reset_box_count, len(plan.reset_box_ids)),
            )
            for label, actual, expected in expected_counts:
                if actual != expected:
                    raise DataConflictError(f"Expected {expected} {label}, affected {actual}")

            result = RepairExecutionResult(
                idempotency_key=idempotency_key,
                status=RepairStatus.APPLIED,
                deleted_product_count=deleted_product_count,
                deleted_detail_count=deleted_detail_count,
                deleted_box_count=deleted_box_count,
                migrated_product_count=migrated_count,
                reset_box_count=reset_box_count,
                message="STA removal repair transaction committed",
            )
            connection.execute(
                text(
                    """
                    INSERT INTO langgraph_sta_recovery_execution (
                        idempotency_key, exception_id, proposal_version,
                        snapshot_hash, status, result_json
                    ) VALUES (
                        :idempotency_key, :exception_id, :proposal_version,
                        :snapshot_hash, :status, :result_json
                    )
                    """
                ),
                {
                    "idempotency_key": idempotency_key,
                    "exception_id": plan.exception_id,
                    "proposal_version": plan.proposal_version,
                    "snapshot_hash": plan.snapshot_hash,
                    "status": result.status.value,
                    "result_json": json.dumps(result.model_dump(mode="json"), ensure_ascii=False),
                },
            )
            return result

    def verify_repair(self, *, tenant_id: str, plan: RemovalRepairPlan) -> tuple[str, ...]:
        del tenant_id
        errors: list[str] = []
        with self.engine.connect() as connection:
            wave_id = connection.execute(
                text("SELECT inbound_plan_id FROM sta_wave WHERE id = :wave_id"),
                {"wave_id": plan.old_sta.wave_id},
            ).scalar_one_or_none()
            if wave_id != plan.new_sta.inbound_plan_id:
                errors.append("wave inbound_plan_id was not migrated")
            if self._count_ids(connection, "sta_shipments_plan_product", plan.delete_product_ids):
                errors.append("target product rows still exist")
            if self._count_ids(connection, "sta_picking_detail", plan.delete_detail_ids):
                errors.append("target picking details still exist")
            if self._count_ids(connection, "sta_picking_box", plan.delete_empty_box_ids):
                errors.append("empty boxes still exist")
            if plan.retained_product_ids:
                statement = text(
                    """
                    SELECT COUNT(*)
                    FROM sta_shipments_plan_product
                    WHERE id IN :ids
                      AND inbound_plan_id = :inbound_plan_id
                      AND inbound_plan_name = :inbound_plan_name
                      AND packing_group_id = :packing_group_id
                    """
                ).bindparams(bindparam("ids", expanding=True))
                migrated = connection.execute(
                    statement,
                    {
                        "ids": plan.retained_product_ids,
                        "inbound_plan_id": plan.new_sta.inbound_plan_id,
                        "inbound_plan_name": plan.new_sta.inbound_plan_name,
                        "packing_group_id": plan.new_sta.packing_group_id,
                    },
                ).scalar_one()
                if migrated != len(plan.retained_product_ids):
                    errors.append("not all retained products use the new STA")
            if plan.reset_box_ids:
                statement = text(
                    """
                    SELECT COUNT(*) FROM sta_picking_box
                    WHERE id IN :ids AND update_weight_flag = 0
                    """
                ).bindparams(bindparam("ids", expanding=True))
                reset = connection.execute(statement, {"ids": plan.reset_box_ids}).scalar_one()
                if reset != len(plan.reset_box_ids):
                    errors.append("not all retained boxes have a fresh delivery baseline")
        return tuple(errors)

    def _lock_plan_rows(self, connection: Connection, plan: RemovalRepairPlan) -> None:
        suffix = "" if connection.dialect.name == "sqlite" else " FOR UPDATE"
        lock_specs = (
            ("sta_wave", (plan.old_sta.wave_id,)),
            (
                "sta_shipments_plan_product",
                (*plan.delete_product_ids, *plan.retained_product_ids),
            ),
            ("sta_picking_detail", plan.delete_detail_ids),
            ("sta_picking_box", (*plan.delete_empty_box_ids, *plan.reset_box_ids)),
        )
        for table, ids in lock_specs:
            if not ids:
                continue
            statement = text(f"SELECT id FROM {table} WHERE id IN :ids{suffix}").bindparams(
                bindparam("ids", expanding=True)
            )
            connection.execute(statement, {"ids": tuple(sorted(set(ids)))})

    @staticmethod
    def _old_sta_from_row(row: RowMapping) -> OldStaContext:
        return OldStaContext(
            wave_id=row["wave_id"],
            wave_picking_no=row["wave_picking_no"],
            inbound_plan_id=row["inbound_plan_id"],
            inbound_plan_name=row["inbound_plan_name"],
            sid=row["sid"],
            sta_rule_compliant=row["sta_rule_compliant"],
            task_id=row["task_id"],
            upload=row["upload"],
        )

    @staticmethod
    def _delete_ids(connection: Connection, table: str, ids: tuple[int, ...]) -> int:
        if not ids:
            return 0
        statement = text(f"DELETE FROM {table} WHERE id IN :ids").bindparams(
            bindparam("ids", expanding=True)
        )
        return connection.execute(statement, {"ids": ids}).rowcount

    @staticmethod
    def _count_ids(connection: Connection, table: str, ids: tuple[int, ...]) -> int:
        if not ids:
            return 0
        statement = text(f"SELECT COUNT(*) FROM {table} WHERE id IN :ids").bindparams(
            bindparam("ids", expanding=True)
        )
        return connection.execute(statement, {"ids": ids}).scalar_one()

    @staticmethod
    def _update_retained_products(connection: Connection, plan: RemovalRepairPlan) -> int:
        if not plan.retained_product_ids:
            return 0
        statement = text(
            """
            UPDATE sta_shipments_plan_product
            SET inbound_plan_name = :inbound_plan_name,
                inbound_plan_id = :inbound_plan_id,
                packing_group_id = :packing_group_id
            WHERE id IN :ids
            """
        ).bindparams(bindparam("ids", expanding=True))
        return connection.execute(
            statement,
            {
                "ids": plan.retained_product_ids,
                "inbound_plan_name": plan.new_sta.inbound_plan_name,
                "inbound_plan_id": plan.new_sta.inbound_plan_id,
                "packing_group_id": plan.new_sta.packing_group_id,
            },
        ).rowcount

    @staticmethod
    def _reset_boxes(connection: Connection, ids: tuple[int, ...]) -> int:
        if not ids:
            return 0
        statement = text(
            "UPDATE sta_picking_box SET update_weight_flag = 0 WHERE id IN :ids"
        ).bindparams(bindparam("ids", expanding=True))
        return connection.execute(statement, {"ids": ids}).rowcount


def initialize_execution_schema(engine: Engine, ddl: str) -> None:
    """Apply the explicit idempotency-table DDL."""

    with engine.begin() as connection:
        connection.exec_driver_sql(ddl)
