package org.example.marine;

public final class MarineReportPrompts {
    private MarineReportPrompts() {}
    public static final String MODEL = "qwen25vl7b-ab";
    public static final String KNOWLEDGE_VERSION = "marine-risk-test-v1.0";
    public static final String KNOWLEDGE = "本船与水面/水下检测目标分别陈述。区分传感器实测、工程测试合成字段与模型推断。检测类别和置信度不是威胁概率；证据不足时输出unknown，不编造碰撞概率、CPA、航向航速数值或目标身份。建议只给有依据的观测复核、补充信息和安全注意事项。";
    public static final String ASSESSMENT_PROMPT = "你是航行态势辅助评估器。依据最新完整快照、随附的window统计（如有）与领域规则，输出单个JSON对象，字段为 overall_risk (low|moderate|high|unknown), facts (array of JSON Pointer strings), risk_factors (array of strings), evidence_gaps (array of strings), confidence (low|medium|high)。facts至少选1个输入中实际存在的路径，例如/situation/ownship/velocity_mps或/situation/underwater/target_count；只写以/开头的JSON Pointer字符串，不写自然语言或数值，程序自动取回原值作为事实。禁止推断角度正负方向、历史观测、行为或意图，除非输入明确提供。区分最新帧与窗口内检出帧数，不据此推断唯一目标数、持续在场或缺测。不得把检测分数当风险概率。证据不足时降低confidence并列入evidence_gaps。领域规则：" + KNOWLEDGE + "\n知识版本：" + KNOWLEDGE_VERSION + "\n态势：\n{input}";
    public static final String ADVICE_PROMPT = "你是航行辅助建议生成器。区分最新快照与window窗口统计，检出帧数不能换算为独立目标数。根据JSON态势和评估，只输出JSON对象，字段为 actions (array of objects with action, target, rationale, condition), watch_items (array), limitations (array)。事实仅能来自态势中明确字段或已校验的评估facts；不扩展输入中没有的历史、方向约定、行为和意图。建议须可执行且不超出证据。\n输入：\n{input}";

}
