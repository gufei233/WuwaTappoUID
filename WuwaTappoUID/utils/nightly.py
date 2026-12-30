"""按绑定每天检查一次，只恢复原用户的有效宝箱任务。"""

import time
from datetime import datetime, timedelta, timezone

from gsuid_core.logger import logger
from gsuid_core.models import Event

from .command_text import command_hint, command_prefix
from .database import ChestTask, Notice, RecoverySchedule, Store, new_id
from .schema import ApiError, AuthenticationError, OperationStopped, WuwaError

ZONE = timezone(timedelta(hours=8))
JOB = "WuwaTappoUID:xw-nightly"
HOURS = {str(n): n for n in range(24)}
HOURS.update({f"{n:02}": n for n in range(10)})
HOURS["关闭"] = -1


async def configure(service, event, argument: str):
    from .service import identity

    if argument not in HOURS:
        raise WuwaError(command_hint("用法：wt定时恢复 0 至 23，或 wt定时恢复 关闭。"))
    hour = HOURS[argument]
    service.require_database()
    async with service.user_lock(identity(event.bot_id, event.user_id)):
        binding = await service.user_binding(event)
        async with service.account_lock(binding.account_id):
            rule = await Store.recovery_rule(binding.id, binding.account_id)
            if rule is None:
                rule = RecoverySchedule(owner_id=binding.id, account_id=binding.account_id)
            rule.hour = hour
            await Store.save(rule)
            if hour < 0:
                return "已关闭当前账号的定时恢复，宝箱任务不变。"
            task = await Store.task(binding.account_id)
            action = ""
            if (
                not task
                or task.owner_id != binding.id
                or task.remaining() <= 0
                or task.status not in ("active", "paused")
            ):
                action = command_hint(" 发送 wt宝箱 开启自动开箱后生效。")
            elif not eligible(task):
                action = " 当前任务已暂停，请手动恢复。"
            return (
                f"已设为每天北京时间 {hour:02}:00 检查当前账号。必要时重登或激活，其他设备可能休眠。"
                f"发送 {command_prefix()}定时恢复 关闭 可取消。{action}"
            )


def eligible(task: ChestTask | None) -> bool:
    return bool(
        task
        and task.remaining() > 0
        and task.paused_at is None
        and (
            (task.status == "active" and not task.pause_reason)
            or (task.status == "paused" and task.pause_reason in ("auth", "device"))
        )
    )


def login_notice(task, account):
    """标记与提醒同事务写入，不依赖通知历史保留天数。"""
    if not eligible(task) or task.xw_login_notice or account.can_recover(task.owner_id):
        return None
    if account.token_state == "expired":
        reason = "桌宠自动开箱已暂停，无法自动恢复。"
    elif (
        task.status == "active"
        and account.token_state == "ready"
        and account.sdk_owner_id == task.owner_id
        and 0 < account.sdk_expires_at <= time.time()
    ):
        reason = "桌宠免验证恢复凭据已到期，当前开箱仍在运行。"
    else:
        return None
    task.xw_login_notice = "xwla" + new_id()[4:]
    hint = (
        "请私聊机器人发送 " + command_prefix() + "登录 重新绑定。"
        if account.domestic
        else "请私聊机器人更新桌宠登录，不要在群里发送凭据。"
    )
    return Notice(
        id=task.xw_login_notice,
        account_id=task.account_id,
        subscription_id=task.subscription_id,
        task_run_id=task.run_id,
        text=reason + hint,
    )


async def check_task(service, snapshot, tick):
    from .service import identity

    if not eligible(snapshot):
        return
    sub = await Store.subscription(snapshot.subscription_id)
    if not sub or not sub.WS_BOT_ID or identity(sub.bot_id, sub.user_id) != snapshot.owner_id:
        return
    event = Event(
        bot_id=sub.bot_id,
        user_id=sub.user_id,
        bot_self_id=sub.bot_self_id,
        user_type=sub.user_type,
        group_id=sub.group_id,
        WS_BOT_ID=sub.WS_BOT_ID,
    )
    async with service.user_lock(snapshot.owner_id):
        async with service.account_lock(snapshot.account_id):
            task = await Store.task(snapshot.account_id)
            day = tick.date().isoformat()
            if (
                not task
                or not eligible(task)
                or task.run_id != snapshot.run_id
                or task.owner_id != snapshot.owner_id
                or task.subscription_id != snapshot.subscription_id
                or service.closing
                or not service.database_ready
            ):
                return
            rule = await Store.recovery_rule(task.owner_id, task.account_id)
            if not rule or rule.hour != tick.hour or rule.last_day == day:
                return
            binding = await Store.binding(task.owner_id)
            if (
                not binding
                or binding.platform != event.bot_id
                or binding.user_id != event.user_id
                or task.owner_id not in await Store.account_owners(task.account_id)
            ):
                return
            account = await Store.account(task.account_id)
            if not account:
                return
            # 先记录日期防止重载重复交换。不切换用户当前选中的账号。
            rule.last_day = day
            await Store.save(rule)
            if account.token_state != "expired" or account.can_recover(task.owner_id):
                try:
                    await service._recover_locked(event, binding, account, task, nightly=True)
                except AuthenticationError:
                    pass
                except ApiError as error:
                    if error.code not in (12001, 12002, 12003, 12005, 12006):
                        raise
                    await Store.save(
                        Notice(
                            subscription_id=task.subscription_id,
                            account_id=task.account_id,
                            text="定时恢复未完成。" + str(error),
                        )
                    )
            account = await Store.account(snapshot.account_id)
            task = await Store.task(snapshot.account_id)
            if not account or not task or not eligible(task) or task.run_id != snapshot.run_id:
                return
            notice = login_notice(task, account)
            if notice:
                await Store.save(task, notice)
    service.wake_notices()


async def sweep(service, tick=None):
    if service.closing or not service.database_ready:
        return
    tick = tick or datetime.now(ZONE)
    failures = 0
    for task in await Store.due_recoveries(tick.hour, tick.date().isoformat()):
        if service.closing or not service.database_ready:
            break
        try:
            await check_task(service, task, tick)
        except OperationStopped:
            break
        except Exception as exc:
            failures += 1
            logger.warning(f"[WuwaTappoUID] 定时恢复跳过一项，异常类型 {type(exc).__name__}")
    logger.info(f"[WuwaTappoUID] 定时恢复检查结束，异常 {failures} 项")


def register(scheduler, owner, service):
    async def run():
        await sweep(service)

    job = scheduler.add_job(
        owner.background_entry(run),
        "cron",
        hour="*",
        minute=0,
        second=0,
        timezone=ZONE,
        id=JOB,
        name="桌宠每日恢复",
        replace_existing=True,
        coalesce=True,
        max_instances=1,
        misfire_grace_time=90,
    )
    logger.info(f"[WuwaTappoUID] 每日恢复已注册，北京时间每个整点，下一次 {getattr(job, 'next_run_time', None)}")
