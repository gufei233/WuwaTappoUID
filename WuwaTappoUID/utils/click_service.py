"""手动增加次数和开箱补点击共用的提交流程，调用方持有账号锁。"""

import time
from typing import TYPE_CHECKING

from .command_text import command_hint
from .database import Account, ChestTask, Store
from .schema import (
    CHEST_CLICK_COST,
    TOKEN_EXPIRED_MESSAGE,
    ApiError,
    AuthenticationError,
    ClicksUnavailable,
    DataError,
    DeviceRequired,
    NetworkError,
    OperationStopped,
    UserInfo,
    WuwaError,
)

if TYPE_CHECKING:
    from .service import Service


async def add_clicks(
    service: "Service", account: Account, number: int, task: ChestTask | None = None, info: UserInfo | None = None
) -> tuple[UserInfo, int, str]:
    if not account.plugin_device:
        if task and not account.can_migrate(task.owner_id):
            raise ClicksUnavailable("当前登录无法自动补点击", "请在原设备补足点击后发送 wt恢复。")
        raise DeviceRequired(service._device_hint(account))

    can_activate = task is None
    if info is None:
        try:
            info = await service._local_or_refresh(account)
        except ApiError as error:
            if not error.is_device_sleep:
                raise
        if info is None or account.device_sleeping:
            info = await service._activate_session(account)
            can_activate = False

    before = info.total_click_count
    refreshed = False
    while True:
        service.check_deadline(task)
        if service.closing:
            raise OperationStopped
        target = info.total_click_count + number
        try:
            synced = await service.api.set_clicks(
                account.token, target, task.expires_at if task else None, room=str(info.room_no or info.id)
            )
        except ApiError as error:
            if error.is_auth:
                await service.expire_account(account)
                raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
            if error.is_device_sleep:
                if task:
                    raise
                await service.mark_sleeping(account)
                if error.click_sent:
                    raise WuwaError(command_hint("点击已发送，结果未确认，请先 wt恢复 再用 wt次数 核对。")) from None
                if not can_activate:
                    raise
                info = await service._activate_session(account)
                can_activate = False
                before = info.total_click_count
                continue
            if error.is_ambiguous_auth or (task and error.code == 10014):
                raise
            # 只有明确拒绝旧累计值时，才基于最新快照重算一次目标。
            info = await service.refresh(account, fresh=True)
            if error.code == 80022 and not refreshed:
                if task and info.remaining >= CHEST_CLICK_COST:
                    return info, info.total_click_count - before, ""
                refreshed = True
                continue
            return info, info.total_click_count - before, str(error)
        except (NetworkError, DataError) as error:
            # 结果不明时只回读，回读本身报休眠也不能触发重提。
            info = await service.refresh(account, fresh=True)
            if task and info.remaining < CHEST_CLICK_COST:
                raise
            return info, info.total_click_count - before, str(error)

        if synced is not None:
            info = synced.merge_saved(account.info)
        info = info.model_copy(update={"total_click_count": max(info.total_click_count, target)})
        account.info = info.model_dump_json()
        account.verified_at = time.time()
        await Store.save(account)
        return info, info.total_click_count - before, ""
