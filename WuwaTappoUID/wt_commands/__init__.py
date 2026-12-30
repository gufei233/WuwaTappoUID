"""wt 命令；显式请求才执行，不注册 AI 工具。"""

import re
from contextlib import AsyncExitStack
from copy import deepcopy

from gsuid_core.bot import Bot
from gsuid_core.config import core_config, plugin_config_store
from gsuid_core.help.utils import register_help
from gsuid_core.models import Event
from gsuid_core.segment import MessageSegment
from gsuid_core.sv import SV, config_sv, get_plugin_available_prefix
from gsuid_core.utils.database.base_models import DatabaseWriteTimeout
from gsuid_core.utils.database.write_gate import WriteGateTimeout
from sqlalchemy.exc import SQLAlchemyError

from ..runtime import login, resources, schedule_resource_retry, service
from ..utils import nightly
from ..utils.api import with_read_cache
from ..utils.backpack import BagFilter
from ..utils.buttons import query_buttons
from ..utils.command_text import command_hint
from ..utils.devices import activation_note
from ..utils.diagnostics import log_exception
from ..utils.help_card import help_text, render_bytes
from ..utils.lifecycle import tracked
from ..utils.render_cache import HelpImageCache
from ..utils.schema import AuthenticationError, OperationStopped, WuwaError
from ..utils.statistics import StatisticsPeriod
from ..utils.subscription import SubscriptionOptions
from ..utils.synthesis import SynthesisOptions


async def help_image() -> bytes:
    return await _help_images.get(get_plugin_available_prefix("WuwaTappoUID"), render_bytes)


SERVICE_COMMANDS = (
    ("WuwaTappo登录", 6, ("登录", "添加token")),
    ("WuwaTappo账号", 6, ("查看", "切换", "信息")),
    ("WuwaTappo账号删除", 6, ("删除",)),
    ("WuwaTappo背包", 6, ("背包",)),
    ("WuwaTappo图鉴", 6, ("图鉴",)),
    ("WuwaTappo合成", 6, ("合成",)),
    ("WuwaTappo兑换", 6, ("兑换",)),
    ("WuwaTappo次数", 6, ("次数", "增加次数")),
    ("WuwaTappo宝箱任务", 6, ("宝箱", "暂停", "恢复", "定时恢复", "自动激活", "关闭自动激活", "停止")),
    ("WuwaTappo开箱统计", 6, ("开箱统计",)),
    ("WuwaTappo通知订阅", 6, ("订阅", "取消订阅")),
    ("WuwaTappo资源更新", 6, ("更新资源",)),
    ("WuwaTappo强制资源更新", 1, ("强制更新资源",)),
    ("WuwaTappo状态", 1, ("状态",)),
    ("WuwaTappo帮助", 6, ("帮助",)),
)


def migrate_service_config() -> None:
    old_name = "WuwaTappo账号与宝箱"
    plugin_configs = plugin_config_store.get_all()
    services = plugin_configs.get("WuwaTappoUID", {}).get("sv", {})
    if old_name in config_sv:
        old = config_sv.pop(old_name)
        for name, pm, _ in SERVICE_COMMANDS:
            if name not in config_sv and name not in services:
                config_sv[name] = {**deepcopy(old), "pm": min(old.get("pm", pm), pm)}
        core_config.lazy_set_config("sv", config_sv)
        if old_name in services:
            del services[old_name]
            plugin_config_store.mark_dirty("WuwaTappoUID")
    elif old_name in services:
        old = services.pop(old_name)
        for name, pm, _ in SERVICE_COMMANDS:
            if name not in services and name not in config_sv:
                services[name] = {**deepcopy(old), "pm": min(old.get("pm", pm), pm)}
        plugin_config_store.mark_dirty("WuwaTappoUID")


async def wt_command(bot: Bot, event: Event) -> None:
    try:
        await execute_command(bot, event)
    except WuwaError as error:
        await bot.send(str(error))


migrate_service_config()
for name, pm, commands in SERVICE_COMMANDS:
    SV(name, pm=pm).on_command(commands, block=True)(wt_command)
register_help("WuwaTappoUID", f"{get_plugin_available_prefix('WuwaTappoUID')}帮助")
_help_images = HelpImageCache()


@tracked(lambda: service.runtime)
@with_read_cache
async def execute_command(bot: Bot, event: Event) -> None:
    async with AsyncExitStack() as request_scope:
        marker = activation_note.set("")
        try:
            await _execute_command(bot, event, request_scope)
        finally:
            activation_note.reset(marker)


async def _execute_command(bot: Bot, event: Event, request_scope: AsyncExitStack) -> None:
    # GS 会把命令本身放在 command，把剥离命令后的参数放在 text。
    command = event.command.strip()
    argument = event.text.strip()
    try:
        if command == "帮助":
            try:
                replies: list[str | bytes] = [await help_image()]
            except WuwaError:
                raise
            except Exception as error:
                log_exception("[WuwaTappoUID] 帮助图片绘制失败，降级返回文字帮助", error)
                replies = [help_text(get_plugin_available_prefix("WuwaTappoUID"))]
        else:
            if command != "状态":
                service.require_database()
            if command == "登录":
                if argument:
                    raise WuwaError(command_hint("请直接发送 wt登录；海外账号请用 wt添加token TOKEN 海外。"))
                replies = await login.create(event)
            elif command == "添加token":
                if event.user_type != "direct":
                    raise WuwaError(command_hint("请撤回公开群聊或频道内的 token，并在私聊中使用 wt添加token。"))
                match = re.fullmatch(r"(\S+)(?:\s+(国服|海外))?", argument)
                if match is None:
                    raise WuwaError(command_hint("用法：wt添加token TOKEN [国服/海外]（仅限私聊）"))
                domestic = None if match[2] is None else 0 if match[2] == "海外" else 1
                replies = await service.bind_token(event, match[1], domestic)
            elif command == "切换":
                if argument:
                    match = re.fullmatch(r"([0-9]{1,18}|\[[0-9]{1,18}\])(?:\s+(国服|海外))?", argument)
                    if match is None:
                        raise WuwaError(command_hint("用法：wt切换 [编号/CUID]（不带参数切到下一个）"))
                    domestic = None if match[2] is None else 0 if match[2] == "海外" else 1
                    replies = [await service.switch(event, match[1], domestic)]
                else:
                    replies = [await service.switch(event)]
            elif command == "删除":
                if argument:
                    match = re.fullmatch(r"([0-9]{1,18}|\[[0-9]{1,18}\])(?:\s+(国服|海外))?", argument)
                    if match is None:
                        raise WuwaError(command_hint("用法：wt删除 [编号/CUID]（不带参数删除当前账号）"))
                    domestic = None if match[2] is None else 0 if match[2] == "海外" else 1
                    replies = [await service.delete_account(event, match[1], domestic)]
                else:
                    replies = [await service.delete_account(event)]
            elif command == "增加次数":
                if re.fullmatch(r"[0-9]{1,18}", argument) is None or int(argument) <= 0:
                    raise WuwaError(command_hint("请输入正整数，例如 wt增加次数1000 或 wt增加次数 1000。"))

                async def increase_started() -> None:
                    await bot.send("正在增加点击次数，请稍候。")

                replies = await service.increase(event, int(argument), increase_started, request_scope=request_scope)
            elif command == "合成":
                options = SynthesisOptions.parse(argument)

                async def synthesis_started() -> None:
                    await bot.send(
                        f"开始{options.mode_name}合成多余物品：本轮{options.scope}，跳过收藏，每种保留 1 件。"
                    )

                replies = await service.synthesize(event, options, synthesis_started, request_scope=request_scope)
            elif command == "兑换":
                if not argument or len(argument.split()) != 1:
                    raise WuwaError(command_hint("用法：wt兑换 兑换码"))
                replies = await service.redeem(event, argument)
            elif command == "开箱统计":
                replies = await service.chest_statistics(event, StatisticsPeriod.parse(argument))
            elif command == "背包":
                replies = await service.query(event, bag=True, filters=BagFilter.parse(argument))
            elif command == "图鉴":
                replies = await service.atlas(event, BagFilter.parse(argument, atlas=True))
            elif command == "订阅":
                replies = [await service.subscribe(event, True, SubscriptionOptions.parse(argument))]
            elif command == "定时恢复":
                replies = [await nightly.configure(service, event, argument)]
            elif argument:
                raise WuwaError(command_hint("这条命令不需要参数，可发送 wt帮助 查看用法。"))
            elif command == "查看":
                replies = [await service.view_accounts(event)]
            elif command == "取消订阅":
                replies = [await service.subscribe(event, False)]
            elif command == "信息":
                replies = await service.info(event)
            elif command == "次数":
                replies = await service.query(event)
            elif command == "宝箱":
                replies = await service.start_or_renew(event)
            elif command == "暂停":
                replies = [await service.pause(event)]
            elif command in ("自动激活", "关闭自动激活"):
                replies = [await nightly.configure(service, event, "", immediate=command == "自动激活")]
            elif command == "恢复":
                replies = [await service.recover(event)]
            elif command == "停止":
                replies = [await service.stop(event)]
            elif command == "状态":
                replies = [await service.status(event)]
            elif command in ("更新资源", "强制更新资源"):
                force = command == "强制更新资源"
                if force and event.user_pm > 1:
                    raise WuwaError("强制更新资源仅限 Bot 管理员使用。")
                await bot.send("开始更新中文名称与物品图库，完成后会回复统计结果。")
                try:
                    replies = [await resources.update(force=force)]
                    if not resources.incomplete:
                        await service.failures.success("resources")
                    elif resources.core_ready:
                        await service.failures.record_network_backoff("resources", "资源更新", replies[0], quiet=True)
                    else:
                        await service.failures.fail("resources", "资源更新", replies[0], blocked_delay=900)
                except OperationStopped:
                    raise
                finally:
                    schedule_resource_retry()
            else:
                replies = [help_text(get_plugin_available_prefix("WuwaTappoUID"))]
    except AuthenticationError as error:
        if command == "恢复":
            replies = [str(error)]
        else:
            try:
                replies = [await service.authentication_message(event, error)]
            except SQLAlchemyError as db_error:
                await service.disable_database(db_error)
                replies = [str(error)]
            except (DatabaseWriteTimeout, WriteGateTimeout):
                replies = [str(error)]
    except WuwaError as error:
        replies = [str(error)]
    except SQLAlchemyError as error:
        await service.disable_database(error)
        replies = [service.database_error]
    except (DatabaseWriteTimeout, WriteGateTimeout):
        replies = [command_hint("服务繁忙，请稍后发送 wt信息 确认当前状态。")]
    except Exception as error:
        log_exception("[WuwaTappoUID] 命令出现意外错误", error)
        replies = [f"命令异常（{type(error).__name__}），已记录；请检查实际状态后再操作。"]
    if activation_note.get():
        replies.append(activation_note.get())
    segments = [
        MessageSegment.image(reply) if isinstance(reply, bytes) else MessageSegment.text(reply) for reply in replies
    ]
    messages = [MessageSegment.node(segments)] if sum(isinstance(reply, bytes) for reply in replies) > 1 else segments
    if event.user_type != "direct" and command not in ("背包", "图鉴", "查看", "帮助"):
        messages = [MessageSegment.at(event.user_id), MessageSegment.text("\n"), *messages]
    if command in ("信息", "次数", "宝箱") and any(isinstance(reply, bytes) for reply in replies):
        await bot.send_option(messages, query_buttons())
    else:
        await bot.send(messages)
