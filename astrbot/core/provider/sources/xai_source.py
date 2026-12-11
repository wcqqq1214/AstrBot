from datetime import date

from astrbot.core.agent.tool import ToolSet

from ..register import register_provider_adapter
from .openai_responses_source import ProviderOpenAIResponses
from .openai_source import ProviderOpenAIOfficial


@register_provider_adapter(
    "xai_chat_completion", "xAI Chat Completion Provider Adapter"
)
class ProviderXAI(ProviderOpenAIOfficial):
    """Legacy xAI Chat Completions adapter."""


@register_provider_adapter("xai_responses", "xAI Responses Provider Adapter")
class ProviderXAIResponses(ProviderOpenAIResponses):
    """xAI Responses adapter with optional Web Search and X Search."""

    _REPLAY_ITEM_TYPES = ProviderOpenAIResponses._REPLAY_ITEM_TYPES | {
        "web_search_call",
        "custom_tool_call",
        "custom_tool_call_output",
    }

    def _build_response_tools(
        self, tools: ToolSet | None, extra_body: dict
    ) -> list[dict]:
        configured_tools = [
            tool
            for tool in extra_body.pop("tools", [])
            if tool["type"] not in {"web_search", "x_search"}
        ]
        configured_functions = {
            tool["name"] for tool in configured_tools if tool["type"] == "function"
        }
        response_tools = [
            tool
            for tool in super()._build_response_tools(tools, extra_body)
            if tool["name"] not in configured_functions
        ]
        native_tools: dict[str, dict] = {}
        for tool_type, filter_name, limit, media_options in (
            (
                "web_search",
                "domains",
                5,
                ("enable_image_understanding", "enable_image_search"),
            ),
            (
                "x_search",
                "x_handles",
                20,
                ("enable_image_understanding", "enable_video_understanding"),
            ),
        ):
            config = self.provider_config.get(f"xai_{tool_type}", {})
            if not config.get("enabled"):
                continue

            filters = {
                name: config[name]
                for name in (f"allowed_{filter_name}", f"excluded_{filter_name}")
                if config.get(name)
            }
            if len(filters) > 1 or any(
                len(values) > limit for values in filters.values()
            ):
                raise ValueError(
                    f"{tool_type} accepts one {filter_name} list with at most {limit} entries."
                )

            tool: dict = {
                "type": tool_type,
                **{key: True for key in media_options if config.get(key)},
            }
            if tool_type == "web_search":
                if filters:
                    tool["filters"] = filters
                location_config = config.get("user_location", {})
                location = {
                    key: location_config[key]
                    for key in ("country", "city", "region", "timezone")
                    if location_config.get(key)
                }
                if location:
                    tool["user_location"] = {"type": "approximate", **location}
            else:
                tool.update(filters)
                start, end = config.get("from_date"), config.get("to_date")
                for key, value in (("from_date", start), ("to_date", end)):
                    if value:
                        if date.fromisoformat(value).isoformat() != value:
                            raise ValueError(f"{key} must use YYYY-MM-DD.")
                        tool[key] = value
                if start and end and start > end:
                    raise ValueError("from_date must be on or before to_date.")
            native_tools[tool_type] = tool

        if native_tools:
            extra_body["include"] = list(
                dict.fromkeys(
                    [*extra_body.get("include", []), "reasoning.encrypted_content"]
                )
            )
        return [*response_tools, *configured_tools, *native_tools.values()]
