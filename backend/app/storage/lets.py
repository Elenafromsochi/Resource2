from typing import Any

from .base import BaseRepository


_MEMBER_BALANCE_CTE = """
WITH balances AS (
    SELECT member_id, SUM(delta) AS balance
    FROM (
        SELECT to_member_id AS member_id, amount AS delta FROM lets_transactions
        UNION ALL
        SELECT from_member_id AS member_id, -amount AS delta FROM lets_transactions
    ) deltas
    GROUP BY member_id
)
"""


class LetsRepository(BaseRepository):
    # Members

    async def create_member(
        self,
        name: str,
        contact: str | None,
        bio: str | None,
        telegram_user_id: int | None,
    ) -> dict[str, Any]:
        row = await self.pool.fetchrow(
            """
            INSERT INTO lets_members (name, contact, bio, telegram_user_id)
            VALUES ($1, $2, $3, $4)
            RETURNING *
            """,
            name,
            contact,
            bio,
            telegram_user_id,
        )
        member = dict(row)
        member['balance'] = 0.0
        return member

    async def get_member(self, member_id: int) -> dict[str, Any] | None:
        row = await self.pool.fetchrow(
            f"""
            {_MEMBER_BALANCE_CTE}
            SELECT m.*, COALESCE(b.balance, 0) AS balance
            FROM lets_members m
            LEFT JOIN balances b ON b.member_id = m.id
            WHERE m.id = $1
            """,
            member_id,
        )
        return self._normalize_member(row) if row else None

    async def list_members(
        self,
        offset: int,
        limit: int,
        search: str | None = None,
    ) -> list[dict[str, Any]]:
        search_value = (search or '').strip()
        if search_value:
            pattern = f'%{search_value}%'
            rows = await self.pool.fetch(
                f"""
                {_MEMBER_BALANCE_CTE}
                SELECT m.*, COALESCE(b.balance, 0) AS balance
                FROM lets_members m
                LEFT JOIN balances b ON b.member_id = m.id
                WHERE m.name ILIKE $1
                   OR COALESCE(m.contact, '') ILIKE $1
                   OR COALESCE(m.bio, '') ILIKE $1
                ORDER BY m.created_at DESC, m.id DESC
                OFFSET $2 LIMIT $3
                """,
                pattern,
                offset,
                limit,
            )
        else:
            rows = await self.pool.fetch(
                f"""
                {_MEMBER_BALANCE_CTE}
                SELECT m.*, COALESCE(b.balance, 0) AS balance
                FROM lets_members m
                LEFT JOIN balances b ON b.member_id = m.id
                ORDER BY m.created_at DESC, m.id DESC
                OFFSET $1 LIMIT $2
                """,
                offset,
                limit,
            )
        return [self._normalize_member(row) for row in rows]

    @staticmethod
    def _normalize_member(row: Any) -> dict[str, Any]:
        member = dict(row)
        member['balance'] = float(member['balance'])
        return member

    # Offers

    async def create_offer(
        self,
        member_id: int,
        title: str,
        description: str | None,
        category: str | None,
        price: float | None,
    ) -> dict[str, Any] | None:
        row = await self.pool.fetchrow(
            """
            INSERT INTO lets_offers (member_id, title, description, category, price)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING *
            """,
            member_id,
            title,
            description,
            category,
            price,
        )
        return await self._attach_offer_member_name(dict(row)) if row else None

    async def get_offer(self, offer_id: int) -> dict[str, Any] | None:
        row = await self.pool.fetchrow(
            'SELECT * FROM lets_offers WHERE id = $1',
            offer_id,
        )
        return await self._attach_offer_member_name(dict(row)) if row else None

    async def list_offers(
        self,
        offset: int,
        limit: int,
        search: str | None,
        category: str | None,
        member_id: int | None,
        active_only: bool,
    ) -> list[dict[str, Any]]:
        search_value = (search or '').strip()
        rows = await self.pool.fetch(
            """
            SELECT o.*, m.name AS member_name
            FROM lets_offers o
            JOIN lets_members m ON m.id = o.member_id
            WHERE (NOT $1::boolean OR o.is_active = TRUE)
              AND ($2::bigint IS NULL OR o.member_id = $2)
              AND ($3::text IS NULL OR o.category = $3)
              AND (
                  $4::text IS NULL
                  OR o.title ILIKE $4
                  OR COALESCE(o.description, '') ILIKE $4
              )
            ORDER BY o.created_at DESC, o.id DESC
            OFFSET $5 LIMIT $6
            """,
            active_only,
            member_id,
            (category or '').strip() or None,
            f'%{search_value}%' if search_value else None,
            offset,
            limit,
        )
        return [self._normalize_offer(dict(row)) for row in rows]

    async def update_offer(
        self,
        offer_id: int,
        updates: dict[str, Any],
    ) -> dict[str, Any] | None:
        if not updates:
            return await self.get_offer(offer_id)
        set_clauses = []
        params: list[Any] = []
        for key, value in updates.items():
            params.append(value)
            set_clauses.append(f'{key} = ${len(params)}')
        set_clauses.append('updated_at = NOW()')
        params.append(offer_id)
        row = await self.pool.fetchrow(
            f"""
            UPDATE lets_offers
            SET {', '.join(set_clauses)}
            WHERE id = ${len(params)}
            RETURNING *
            """,
            *params,
        )
        return await self._attach_offer_member_name(dict(row)) if row else None

    async def delete_offer(self, offer_id: int) -> None:
        await self.pool.execute('DELETE FROM lets_offers WHERE id = $1', offer_id)

    async def _attach_offer_member_name(self, offer: dict[str, Any]) -> dict[str, Any]:
        member = await self.get_member(offer['member_id'])
        offer['member_name'] = member['name'] if member else None
        return self._normalize_offer(offer)

    @staticmethod
    def _normalize_offer(offer: dict[str, Any]) -> dict[str, Any]:
        if offer.get('price') is not None:
            offer['price'] = float(offer['price'])
        return offer

    # Wants

    async def create_want(
        self,
        member_id: int,
        title: str,
        description: str | None,
        category: str | None,
    ) -> dict[str, Any] | None:
        row = await self.pool.fetchrow(
            """
            INSERT INTO lets_wants (member_id, title, description, category)
            VALUES ($1, $2, $3, $4)
            RETURNING *
            """,
            member_id,
            title,
            description,
            category,
        )
        return await self._attach_want_member_name(dict(row)) if row else None

    async def get_want(self, want_id: int) -> dict[str, Any] | None:
        row = await self.pool.fetchrow(
            'SELECT * FROM lets_wants WHERE id = $1',
            want_id,
        )
        return await self._attach_want_member_name(dict(row)) if row else None

    async def list_wants(
        self,
        offset: int,
        limit: int,
        search: str | None,
        category: str | None,
        member_id: int | None,
        active_only: bool,
    ) -> list[dict[str, Any]]:
        search_value = (search or '').strip()
        rows = await self.pool.fetch(
            """
            SELECT w.*, m.name AS member_name
            FROM lets_wants w
            JOIN lets_members m ON m.id = w.member_id
            WHERE (NOT $1::boolean OR w.is_active = TRUE)
              AND ($2::bigint IS NULL OR w.member_id = $2)
              AND ($3::text IS NULL OR w.category = $3)
              AND (
                  $4::text IS NULL
                  OR w.title ILIKE $4
                  OR COALESCE(w.description, '') ILIKE $4
              )
            ORDER BY w.created_at DESC, w.id DESC
            OFFSET $5 LIMIT $6
            """,
            active_only,
            member_id,
            (category or '').strip() or None,
            f'%{search_value}%' if search_value else None,
            offset,
            limit,
        )
        return [dict(row) for row in rows]

    async def update_want(
        self,
        want_id: int,
        updates: dict[str, Any],
    ) -> dict[str, Any] | None:
        if not updates:
            return await self.get_want(want_id)
        set_clauses = []
        params: list[Any] = []
        for key, value in updates.items():
            params.append(value)
            set_clauses.append(f'{key} = ${len(params)}')
        set_clauses.append('updated_at = NOW()')
        params.append(want_id)
        row = await self.pool.fetchrow(
            f"""
            UPDATE lets_wants
            SET {', '.join(set_clauses)}
            WHERE id = ${len(params)}
            RETURNING *
            """,
            *params,
        )
        return await self._attach_want_member_name(dict(row)) if row else None

    async def delete_want(self, want_id: int) -> None:
        await self.pool.execute('DELETE FROM lets_wants WHERE id = $1', want_id)

    async def _attach_want_member_name(self, want: dict[str, Any]) -> dict[str, Any]:
        member = await self.get_member(want['member_id'])
        want['member_name'] = member['name'] if member else None
        return want

    # Transactions

    async def create_transaction(
        self,
        from_member_id: int,
        to_member_id: int,
        amount: float,
        description: str | None,
        offer_id: int | None,
        want_id: int | None,
    ) -> dict[str, Any] | None:
        row = await self.pool.fetchrow(
            """
            INSERT INTO lets_transactions (
                from_member_id, to_member_id, amount, description, offer_id, want_id
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING *
            """,
            from_member_id,
            to_member_id,
            amount,
            description,
            offer_id,
            want_id,
        )
        return await self._attach_transaction_member_names(dict(row)) if row else None

    async def list_transactions(
        self,
        member_id: int | None,
        offset: int,
        limit: int,
    ) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            """
            SELECT t.*, fm.name AS from_member_name, tm.name AS to_member_name
            FROM lets_transactions t
            JOIN lets_members fm ON fm.id = t.from_member_id
            JOIN lets_members tm ON tm.id = t.to_member_id
            WHERE $1::bigint IS NULL OR t.from_member_id = $1 OR t.to_member_id = $1
            ORDER BY t.created_at DESC, t.id DESC
            OFFSET $2 LIMIT $3
            """,
            member_id,
            offset,
            limit,
        )
        return [self._normalize_transaction(dict(row)) for row in rows]

    async def _attach_transaction_member_names(
        self,
        transaction: dict[str, Any],
    ) -> dict[str, Any]:
        from_member = await self.get_member(transaction['from_member_id'])
        to_member = await self.get_member(transaction['to_member_id'])
        transaction['from_member_name'] = from_member['name'] if from_member else None
        transaction['to_member_name'] = to_member['name'] if to_member else None
        return self._normalize_transaction(transaction)

    @staticmethod
    def _normalize_transaction(transaction: dict[str, Any]) -> dict[str, Any]:
        transaction['amount'] = float(transaction['amount'])
        return transaction
