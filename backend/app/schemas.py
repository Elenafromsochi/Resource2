from datetime import datetime

from pydantic import BaseModel
from pydantic import Field


class ChannelCreate(BaseModel):
    value: str


class ChannelOut(BaseModel):
    id: int
    username: str | None
    title: str
    channel_type: str
    link: str | None
    updated_at: datetime | None = None


class ChannelListResponse(BaseModel):
    items: list[ChannelOut]
    next_offset: int | None


class ChannelDetailsResponse(BaseModel):
    id: int
    username: str | None
    title: str
    channel_type: str
    link: str | None
    about: str | None
    members_count: int | None


class RefreshMessagesRequest(BaseModel):
    date_from: datetime
    date_to: datetime
    channel_ids: list[int] | None = None


class RenderMessagesRequest(BaseModel):
    channel_id: int
    date_from: datetime
    date_to: datetime


class RefreshMessagesChannelStat(BaseModel):
    channel_id: int
    channel_title: str | None = None
    total: int
    created: int
    updated: int


class RefreshMessagesResponse(BaseModel):
    total: int
    created: int
    updated: int
    channels: list[RefreshMessagesChannelStat] = Field(default_factory=list)


class RenderMessagesResponse(BaseModel):
    channel_id: int
    messages: list[str] = Field(default_factory=list)


class AnalyzeRenderedMessagesRequest(BaseModel):
    prompt_id: int
    messages: list[str] = Field(default_factory=list)


class AnalyzeSelectedChannelsRequest(BaseModel):
    prompt_id: int
    channel_ids: list[int] = Field(default_factory=list)
    date_from: datetime
    date_to: datetime


class AnalyzeRenderedMessagesResponse(BaseModel):
    prompt_id: int
    prompt_title: str
    analysis: str


class RefreshUserStatsResponse(BaseModel):
    users_updated: int
    channels_with_messages: int
    messages_total: int
    errors: list[str] = Field(default_factory=list)


class UserChannelMessagesOut(BaseModel):
    channel_id: int
    messages_count: int


class UserOut(BaseModel):
    id: int
    username: str | None
    first_name: str | None
    last_name: str | None
    bio: str | None
    photo: str | None
    channel_messages: list[UserChannelMessagesOut] = Field(default_factory=list)
    updated_at: datetime | None = None


class UserListResponse(BaseModel):
    items: list[UserOut]
    next_offset: int | None


class UserGroupOut(BaseModel):
    id: int
    username: str | None
    title: str
    channel_type: str
    link: str | None


class UserDetailsResponse(BaseModel):
    id: int
    username: str | None
    first_name: str | None
    last_name: str | None
    bio: str | None
    photo: str | None
    phone: str | None
    groups: list[UserGroupOut]


class PromptCreate(BaseModel):
    title: str
    text: str


class PromptUpdate(BaseModel):
    title: str
    text: str


class PromptOut(BaseModel):
    id: int
    title: str
    text: str
    created_at: datetime | None = None
    updated_at: datetime | None = None


class LetsMemberCreate(BaseModel):
    name: str
    contact: str | None = None
    bio: str | None = None
    telegram_user_id: int | None = None


class LetsMemberOut(BaseModel):
    id: int
    telegram_user_id: int | None
    name: str
    contact: str | None
    bio: str | None
    balance: float
    created_at: datetime | None = None
    updated_at: datetime | None = None


class LetsMemberListResponse(BaseModel):
    items: list[LetsMemberOut]
    next_offset: int | None


class LetsOfferCreate(BaseModel):
    member_id: int
    title: str
    description: str | None = None
    category: str | None = None
    price: float | None = None


class LetsOfferUpdate(BaseModel):
    title: str | None = None
    description: str | None = None
    category: str | None = None
    price: float | None = None
    is_active: bool | None = None


class LetsOfferOut(BaseModel):
    id: int
    member_id: int
    member_name: str | None = None
    title: str
    description: str | None
    category: str | None
    price: float | None
    is_active: bool
    created_at: datetime | None = None
    updated_at: datetime | None = None


class LetsOfferListResponse(BaseModel):
    items: list[LetsOfferOut]
    next_offset: int | None


class LetsWantCreate(BaseModel):
    member_id: int
    title: str
    description: str | None = None
    category: str | None = None


class LetsWantUpdate(BaseModel):
    title: str | None = None
    description: str | None = None
    category: str | None = None
    is_active: bool | None = None


class LetsWantOut(BaseModel):
    id: int
    member_id: int
    member_name: str | None = None
    title: str
    description: str | None
    category: str | None
    is_active: bool
    created_at: datetime | None = None
    updated_at: datetime | None = None


class LetsWantListResponse(BaseModel):
    items: list[LetsWantOut]
    next_offset: int | None


class LetsTransactionCreate(BaseModel):
    from_member_id: int
    to_member_id: int
    amount: float
    description: str | None = None
    offer_id: int | None = None
    want_id: int | None = None


class LetsTransactionOut(BaseModel):
    id: int
    from_member_id: int
    from_member_name: str | None = None
    to_member_id: int
    to_member_name: str | None = None
    amount: float
    description: str | None
    offer_id: int | None
    want_id: int | None
    created_at: datetime | None = None


class LetsTransactionListResponse(BaseModel):
    items: list[LetsTransactionOut]
    next_offset: int | None
