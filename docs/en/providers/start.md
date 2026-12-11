# Connecting Model Services

AstrBot supports the native API formats of OpenAI, Google GenAI, and Anthropic. You can connect any model service provider that conforms to one of these three API formats.

> [!NOTE]
> If you are located in mainland China, we strongly recommend using **official model providers** or compliant providers that follow local laws and regulations, for example:
>
> - [MoonshotAI](https://moonshot.cn/)
> - [GLM](https://bigmodel.cn/)
> - [MiniMax](https://www.minimax.io/)
> - [Qwen](https://qwen.ai/apiplatform)
> - [DeepSeek](https://deepseek.com/)
>
> These providers support the OpenAI API format. You can find the API Base URL and API Key from their documentation and fill them into AstrBot provider settings.
>
> Please note that using non-compliant third-party model services may introduce availability, privacy, or legal risks. For details, see the [EULA](https://github.com/AstrBotDevs/AstrBot/blob/master/EULA.md).

For example, you may choose to connect model services provided by (but not limited to):

- Official OpenAI model services ([OpenAI](https://openai.com/))
- Official Anthropic model services ([Anthropic](https://www.anthropic.com/))
- Google's Gemini model services via Google Cloud ([Google Cloud](https://cloud.google.com/))
- OpenRouter model services ([OpenRouter](https://openrouter.ai/))

## Integration Steps Using DeepSeek as an Example

Using DeepSeek as an example, assuming you have registered and logged in to a DeepSeek account, the steps to connect are:

1. Go to the DeepSeek Console (https://platform.deepseek.com/).
2. Click the "API Keys" menu in the left sidebar, create a new API Key, and copy the key.
3. Click the "API Documentation" link near the bottom of the left sidebar to open the API documentation page.
4. On the API documentation page, find the section about the "OpenAI-compatible interface" and note the API Base URL, for example `https://api.deepseek.com/v1`. (If there is no `/v1`, please add `/v1`.)
5. Open **Providers → Chat Completion**, click **Add**, and select `DeepSeek`. For other OpenAI-compatible services, select `OpenAI Compatible`. Enter the provider name, `API Key`, and `API Base URL`.
6. Click **Save and Fetch Models**, find the desired model, click `+`, and make sure it is enabled. If the model list cannot be fetched, click **Save Configuration**, then **Custom Model** and enter the model ID. Use **Test Model** beside the model to check connectivity.
7. Open **Config**, select the profile to use, and go to **AI → Model**. Set **Chat Model** to the model you just added, then click **Save Configuration** at the bottom right. This setting is for AstrBot built-in AI.

## xAI Web Search and X Search

In **Providers → Chat Completion**, add an **xAI** source and use a Grok model that supports server-side tools. Open the source's **Advanced Configuration** to enable **Web Search**, **X Search**, or both. The model decides when to search.

- **Web Search** bills US$5 per 1,000 calls. Use either the allowed or excluded domain list, with up to five domains. You can also configure image search, image understanding, and approximate location. Web Search image understanding also applies to images found by X Search when both tools are enabled.
- **X Search** bills US$5 per 1,000 posts fetched and US$10 per 1,000 profiles fetched. Use either handle list, with up to 20 usernames without the at sign. The date range is UTC and uses `YYYY-MM-DD`. The start date is inclusive and the end date is exclusive. Image and video understanding can be enabled separately.

Both search tools are off by default. Model token charges apply separately. WebChat shows links to sources cited in replies, including X posts.

**Previous entry → current entry** — xAI Chat Completions **Enable native search** (Live Search) → xAI Responses **Advanced Configuration → Enable Web Search**. Existing xAI `openai_responses` sources keep their existing web search option. To switch an existing source, stop AstrBot and set the source's `type` to `xai_responses` in `data/cmd_config.json`. Update any explicit adapter type override on a model under that source. Keep the source ID and model IDs, restart AstrBot, then enable the tools you want.

## Using Environment Variables to Load Keys

> Introduced in v4.13.0.

You can use environment variables to load provider API keys. In the provider configuration page, set the API Key field to `$ENV_VARIABLE_NAME`, for example: `$DEEPSEEK_API_KEY`.
