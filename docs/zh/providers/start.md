# 接入模型服务

AstrBot 适配了 OpenAI、Google GenAI、Anthropic 三种原生 API 格式。您可以接入任意符合这三种 API 格式之一的模型服务提供商。

> [!NOTE]
> 如果您位于中国大陆境内，我们强烈建议您使用符合当地法律法规的由**模型厂商官方提供的**或经过备案的模型服务提供商，例如：
> 
> - [MoonshotAI](https://moonshot.cn/)
> - [GLM](https://bigmodel.cn/)
> - [MiniMax](https://www.minimax.io/)
> - [Qwen](https://qwen.ai/apiplatform)
> - [DeepSeek](https://deepseek.com/)
>
> 上述提供商均支持 OpenAI API 格式，您可以通过其文档中有关 “OpenAI 格式接入” 的说明，找到 API Base URL 及 API Key，然后将其填入 AstrBot 的提供商配置中。
> 
> 请注意，使用未经备案的第三方模型服务提供商可能会导致服务不可用、信息泄露或其他法律风险，请谨慎选择。更多内容，请阅读我们的最终用户许可协议（[EULA](https://github.com/AstrBotDevs/AstrBot/blob/master/EULA.md)）。

例如，您可以选择接入如下（但不限于）模型提供商提供的模型服务：

- OpenAI 官方提供的模型服务（[OpenAI 官方网站](https://openai.com/)）
- Anthropic 官方提供的模型服务（[Anthropic 官方网站](https://www.anthropic.com/)）
- Google 提供的 Gemini 模型服务（[Google Cloud 官方网站](https://cloud.google.com/)）
- OpenRouter 提供的模型服务（[OpenRouter 官方网站](https://openrouter.ai/)）

## 以 DeepSeek 为例的接入步骤

以 DeepSeek 为例，假设您已经注册并登录了 DeepSeek 账户，接入步骤如下：

- 进入 [DeepSeek 控制台](https://platform.deepseek.com/)。
- 点击左侧导航栏的 “API Keys” 菜单，创建一个新的 API Key，并复制该 Key。
- 点击左侧导航栏下方的 “接口文档” 链接，进入 API 文档页面。
- 在 API 文档页面中，找到 “OpenAI 兼容接口” 相关的内容，记下 API Base URL，例如 `https://api.deepseek.com/v1`。（如果没有 /v1，就请加上 /v1）。
- 打开「模型提供商」→「对话」，点击「新增」，选择 `DeepSeek`。其他兼容 OpenAI API 的服务可选择 `OpenAI Compatible`。填写提供商名称、`API Key` 和 `API Base URL`。
- 点击「保存并获取模型」，找到想使用的模型，点击右侧 `+` 并确认模型已启用。如果无法获取模型列表，可先「保存配置」，再点击「自定义模型」并填写模型 ID。可通过模型旁的「测试模型」检查连通性。
- 进入「配置文件」，选择要使用的配置文件，在「AI」→「模型」中将「对话模型」设为刚添加的模型，点击右下角「保存配置」。此项用于 AstrBot 内置 AI。

## xAI 网页搜索与 X 搜索

打开「模型提供商 → 对话」，新增 **xAI** 来源并添加支持服务端工具的 Grok 模型。在该来源的「高级配置」中，可独立启用「网页搜索」和「X 搜索」。模型根据对话内容决定何时搜索。

- **网页搜索**每 1,000 次调用收费 5 美元。域名允许列表与排除列表任选其一，最多填写 5 个域名。还可配置图片搜索、图片理解和大致位置。两个搜索工具都启用时，网页搜索的图片理解也适用于 X 搜索找到的图片。
- **X 搜索**每取回 1,000 条帖子收费 5 美元，每取回 1,000 个用户资料收费 10 美元。账号允许列表与排除列表任选其一，最多填写 20 个用户名。日期使用 UTC，格式为 `YYYY-MM-DD`，包含起始日期，排除结束日期。图片理解和视频理解可以独立启用。

两个搜索工具默认关闭，模型 token 费用另计。网页聊天会展示回复引用的来源链接，包括 X 帖子。

**旧入口 → 新入口**：xAI Chat Completions 的「启用原生搜索功能」（Live Search）→ xAI Responses 的「高级配置 → 启用网页搜索」。现有 xAI `openai_responses` 来源继续使用原有的网页搜索选项。若要切换现有来源，先停止 AstrBot，在 `data/cmd_config.json` 中将该来源的 `type` 改为 `xai_responses`，并同步修改该来源下模型显式覆盖的适配器类型。保留来源和模型 ID，重启后启用所需工具。

## 使用环境变量加载 Key

> v4.13.0 之后引入

支持使用环境变量加载模型服务提供商的 API Key。在提供商配置页面，将 API Key 一栏填写为 `$环境变量名称` 的名称即可，例如填写 `$DEEPSEEK_API_KEY`。
