from fastapi import APIRouter
from fastapi import Query
from fastapi import Request

from app.exceptions import AppException
from app.exceptions import LetsMemberNotFoundError
from app.exceptions import LetsOfferNotFoundError
from app.exceptions import LetsWantNotFoundError
from app.schemas import LetsMemberCreate
from app.schemas import LetsMemberListResponse
from app.schemas import LetsMemberOut
from app.schemas import LetsOfferCreate
from app.schemas import LetsOfferListResponse
from app.schemas import LetsOfferOut
from app.schemas import LetsOfferUpdate
from app.schemas import LetsTransactionCreate
from app.schemas import LetsTransactionListResponse
from app.schemas import LetsTransactionOut
from app.schemas import LetsWantCreate
from app.schemas import LetsWantListResponse
from app.schemas import LetsWantOut
from app.schemas import LetsWantUpdate


router = APIRouter(prefix='/lets')


def _clean(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


# Members

@router.post('/members', response_model=LetsMemberOut)
async def create_member(payload: LetsMemberCreate, request: Request):
    name = payload.name.strip()
    if not name:
        raise AppException('Member name is required')
    return await request.app.state.storage.lets.create_member(
        name=name,
        contact=_clean(payload.contact),
        bio=_clean(payload.bio),
        telegram_user_id=payload.telegram_user_id,
    )


@router.get('/members', response_model=LetsMemberListResponse)
async def list_members(
    request: Request,
    offset: int = Query(0),
    limit: int = Query(30),
    search: str | None = Query(None),
):
    items = await request.app.state.storage.lets.list_members(offset, limit, search)
    next_offset = offset + limit if len(items) == limit else None
    return {'items': items, 'next_offset': next_offset}


@router.get('/members/{member_id}', response_model=LetsMemberOut)
async def get_member(member_id: int, request: Request):
    member = await request.app.state.storage.lets.get_member(member_id)
    if not member:
        raise LetsMemberNotFoundError()
    return member


# Offers

@router.post('/offers', response_model=LetsOfferOut)
async def create_offer(payload: LetsOfferCreate, request: Request):
    storage = request.app.state.storage
    if not await storage.lets.get_member(payload.member_id):
        raise LetsMemberNotFoundError()
    title = payload.title.strip()
    if not title:
        raise AppException('Offer title is required')
    if payload.price is not None and payload.price < 0:
        raise AppException('Price must not be negative')
    return await storage.lets.create_offer(
        member_id=payload.member_id,
        title=title,
        description=_clean(payload.description),
        category=_clean(payload.category),
        price=payload.price,
    )


@router.get('/offers', response_model=LetsOfferListResponse)
async def list_offers(
    request: Request,
    offset: int = Query(0),
    limit: int = Query(30),
    search: str | None = Query(None),
    category: str | None = Query(None),
    member_id: int | None = Query(None),
    active_only: bool = Query(True),
):
    items = await request.app.state.storage.lets.list_offers(
        offset,
        limit,
        search,
        category,
        member_id,
        active_only,
    )
    next_offset = offset + limit if len(items) == limit else None
    return {'items': items, 'next_offset': next_offset}


@router.patch('/offers/{offer_id}', response_model=LetsOfferOut)
async def update_offer(offer_id: int, payload: LetsOfferUpdate, request: Request):
    storage = request.app.state.storage
    if not await storage.lets.get_offer(offer_id):
        raise LetsOfferNotFoundError()
    updates = payload.model_dump(exclude_unset=True)
    if 'title' in updates:
        title = (updates['title'] or '').strip()
        if not title:
            raise AppException('Offer title is required')
        updates['title'] = title
    for key in ('description', 'category'):
        if key in updates:
            updates[key] = _clean(updates[key])
    if updates.get('price') is not None and updates['price'] < 0:
        raise AppException('Price must not be negative')
    offer = await storage.lets.update_offer(offer_id, updates)
    if not offer:
        raise LetsOfferNotFoundError()
    return offer


@router.delete('/offers/{offer_id}')
async def delete_offer(offer_id: int, request: Request):
    storage = request.app.state.storage
    if not await storage.lets.get_offer(offer_id):
        raise LetsOfferNotFoundError()
    await storage.lets.delete_offer(offer_id)
    return {'status': 'deleted'}


# Wants

@router.post('/wants', response_model=LetsWantOut)
async def create_want(payload: LetsWantCreate, request: Request):
    storage = request.app.state.storage
    if not await storage.lets.get_member(payload.member_id):
        raise LetsMemberNotFoundError()
    title = payload.title.strip()
    if not title:
        raise AppException('Want title is required')
    return await storage.lets.create_want(
        member_id=payload.member_id,
        title=title,
        description=_clean(payload.description),
        category=_clean(payload.category),
    )


@router.get('/wants', response_model=LetsWantListResponse)
async def list_wants(
    request: Request,
    offset: int = Query(0),
    limit: int = Query(30),
    search: str | None = Query(None),
    category: str | None = Query(None),
    member_id: int | None = Query(None),
    active_only: bool = Query(True),
):
    items = await request.app.state.storage.lets.list_wants(
        offset,
        limit,
        search,
        category,
        member_id,
        active_only,
    )
    next_offset = offset + limit if len(items) == limit else None
    return {'items': items, 'next_offset': next_offset}


@router.patch('/wants/{want_id}', response_model=LetsWantOut)
async def update_want(want_id: int, payload: LetsWantUpdate, request: Request):
    storage = request.app.state.storage
    if not await storage.lets.get_want(want_id):
        raise LetsWantNotFoundError()
    updates = payload.model_dump(exclude_unset=True)
    if 'title' in updates:
        title = (updates['title'] or '').strip()
        if not title:
            raise AppException('Want title is required')
        updates['title'] = title
    for key in ('description', 'category'):
        if key in updates:
            updates[key] = _clean(updates[key])
    want = await storage.lets.update_want(want_id, updates)
    if not want:
        raise LetsWantNotFoundError()
    return want


@router.delete('/wants/{want_id}')
async def delete_want(want_id: int, request: Request):
    storage = request.app.state.storage
    if not await storage.lets.get_want(want_id):
        raise LetsWantNotFoundError()
    await storage.lets.delete_want(want_id)
    return {'status': 'deleted'}


# Transactions

@router.post('/transactions', response_model=LetsTransactionOut)
async def create_transaction(payload: LetsTransactionCreate, request: Request):
    storage = request.app.state.storage
    if payload.from_member_id == payload.to_member_id:
        raise AppException('Cannot exchange with the same member')
    if payload.amount <= 0:
        raise AppException('Amount must be positive')
    if not await storage.lets.get_member(payload.from_member_id):
        raise LetsMemberNotFoundError('Payer member is not found')
    if not await storage.lets.get_member(payload.to_member_id):
        raise LetsMemberNotFoundError('Recipient member is not found')
    if payload.offer_id is not None and not await storage.lets.get_offer(payload.offer_id):
        raise LetsOfferNotFoundError()
    if payload.want_id is not None and not await storage.lets.get_want(payload.want_id):
        raise LetsWantNotFoundError()
    return await storage.lets.create_transaction(
        from_member_id=payload.from_member_id,
        to_member_id=payload.to_member_id,
        amount=payload.amount,
        description=_clean(payload.description),
        offer_id=payload.offer_id,
        want_id=payload.want_id,
    )


@router.get('/transactions', response_model=LetsTransactionListResponse)
async def list_transactions(
    request: Request,
    offset: int = Query(0),
    limit: int = Query(30),
    member_id: int | None = Query(None),
):
    items = await request.app.state.storage.lets.list_transactions(
        member_id,
        offset,
        limit,
    )
    next_offset = offset + limit if len(items) == limit else None
    return {'items': items, 'next_offset': next_offset}
