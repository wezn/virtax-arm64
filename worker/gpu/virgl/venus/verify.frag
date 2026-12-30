#version 450
layout(input_attachment_index = 0, set = 0, binding = 0) uniform subpassInput source;
layout(push_constant) uniform Verify { uint bias; } test;
void main() {
    uvec4 actual = uvec4(round(subpassLoad(source) * 255.0));
    uvec4 expected = uvec4(uvec2(gl_FragCoord.xy), 255u, 255u);
    expected.x += test.bias;
    if (any(notEqual(actual, expected))) discard;
}
