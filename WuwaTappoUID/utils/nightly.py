"""按绑定每天检查一次，只恢复原用户的有效宝箱任务。"""

import time
from datetime import datetime, timedelta, timezone

from gsuid_core.logger import logger
from gsuid_core.models import Event

from .command_text import command_hint, command_prefix
from .database import ChestTask, Notice, RecoverySchedule, Store, new_id
from .schema import OperationStopped, WuwaError

ZONE = timezone(timedelta(hours=8))
JOB = "WuwaTappoUID:xw-nightly"
HOURS = {str(n): n for n in range(24)}
HOURS.update({f"{n:02}": n for n in range(10)})
HOURS["关闭"] = -1


def next_check(rule: RecoverySchedule | None, now: datetime | None = None) -> float | None:
    if rule is None or rule.hour < 0 or rule.immediate:
        return None
    now = now or datetime.now(ZONE)
    target = now.replace(hour=rule.hour, minute=0, second=0, microsecond=0)
    if target <= now or rule.last_day == now.date().isoformat():
        target += timedelta(days=1)
    return target.timestamp()


def before_expiry(rule: RecoverySchedule | None, task: ChestTask) -> bool:
    stamp = next_check(rule)
    return stamp is not None and stamp < task.expires_at


async def configure(service, event, argument: str, *, immediate: bool | None = None):
    from .service import identity

    if immediate is None and argument not in HOURS:
        raise WuwaError(command_hint("用法：wt定时恢复 0 至 23，或 wt定时恢复 关闭。"))
    service.require_database()
    async with service.user_lock(identity(event.bot_id, event.user_id)):
        binding = await service.user_binding(event)
        async with service.account_lock(binding.account_id):
            rule = await Store.recovery_rule(binding.id, binding.account_id)
            if rule is None:
                rule = RecoverySchedule(owner_id=binding.id, account_id=binding.account_id)
            if immediate is None:
                if argument == "关闭" and rule.immediate:
                    return "定时恢复未开启，当前仍为即时自动激活。"
                rule.hour = HOURS[argument]
                if rule.hour >= 0:
                    rule.immediate = False
            else:
                rule.immediate = immediate
                if immediate:
                    rule.hour = -1
            task = await Store.task(binding.account_id)
            account = await Store.account(binding.account_id)
            if not account:
                raise WuwaError("绑定的账号数据缺失。")
            message = f"当前账号已设为{rule.label}。"
            if rule.immediate or rule.hour >= 0:
                message += "激活或免验证重登可能让电脑端休眠。"
                if not account.plugin_device and not account.can_recover(binding.id):
                    message += command_hint("外部或未知设备不能自动激活，请先 wt登录。")
            if not task or task.owner_id != binding.id or not eligible(task):
                await Store.save(rule)
                return message + (
                    command_hint(" 可发送 wt宝箱 开启新任务。") if not task or task.remaining() <= 0 else ""
                )
            waiting = task.status == "paused" or account.renew_unsupported
            task.recovery_pending = waiting and rule.immediate
            if waiting and not rule.immediate:
                check = next_check(rule)
                if check is None or check >= task.expires_at:
                    message += command_hint(" 本轮到期前没有定时恢复，请发送 wt恢复。")
                else:
                    message += f" 下次检查 {datetime.fromtimestamp(check, ZONE):%m-%d %H:%M}。"
            await Store.save(rule, task)
    if task.recovery_pending:
        result = await check_task(service, task, None)
        if result:
            message += " " + result
    return message


async def pause_notice(task, account, reason: str) -> Notice | None:
    """由调用方与任务一起保存。只有实际能在到期前恢复才省略暂停提醒。"""
    task.recovery_pending = False
    rule = await Store.recovery_rule(task.owner_id, task.account_id)
    needs_login = task.pause_reason == "auth" or account.renew_unsupported or not account.plugin_device
    can_handle = account.can_recover(task.owner_id) if needs_login else account.plugin_device
    if can_handle and eligible(task):
        if rule and rule.immediate and time.time() - task.last_recovery >= 60:
            task.recovery_pending = True
            return None
        if before_expiry(rule, task):
            return None
        if rule and rule.hour >= 0:
            reason += " 下次定时恢复已赶不上本轮到期。"
    return Notice(subscription_id=task.subscription_id, account_id=task.account_id, text=reason)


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
            automatic = tick is None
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
            if not rule:
                return
            if automatic:
                if not rule.immediate or not task.recovery_pending:
                    return
            elif rule.hour != tick.hour or rule.last_day == tick.date().isoformat():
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
            # 调用前持久化本次授权，热重载后不重复换取凭据。
            if not automatic:
                rule.last_day = tick.date().isoformat()
            task.recovery_pending = False
            task.last_recovery = time.time()
            await Store.save(rule, task)
            try:
                answer = await service._recover_locked(event, binding, account, task, nightly=True)
            except OperationStopped:
                raise
            except WuwaError as error:
                answer = str(error)
            else:
                if not answer:
                    service.wake_notices()
                    return "已完成恢复检查。" if automatic else None
            current = await Store.task(snapshot.account_id)
            if current and current.run_id == snapshot.run_id and current.subscription_id == snapshot.subscription_id:
                mode = "自动" if automatic else "定时"
                await Store.save(
                    Notice(
                        subscription_id=current.subscription_id,
                        account_id=account.id,
                        text=mode + "恢复未完成。" + answer,
                    )
                )
    service.wake_notices()
    return "恢复未完成，请查看原会话的通知。"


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
