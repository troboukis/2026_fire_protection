// Display-referred RGB throughout. No second colour transform on the output.
varying vec3 point;
varying float depth;
uniform float span, burnSpan, stepCount, eyeDistance;
uniform sampler2D outer, inner, shade, footprint;
uniform bool satellite, perimeter, dnbr, antinero;
uniform sampler2D severity, works, worksNear;
uniform float severitySpan;
uniform vec3 workFrame, nearFrame;

void main() {
  vec2 p = point.xz / span;
  vec2 uv = p + .5;
  float edge = max(abs(p.x), abs(p.y));
  // Shading was calculated at grid nodes rather than pixel centres.
  float light = texture2D(shade, p * ((stepCount-1.) / stepCount) + .5).r - .5294;
  float luminance = clamp(1.0 + light * 1.65, .38, 1.72);
  vec3 water = vec3(.035,.157,.207);
  vec3 color;
  if (satellite) {
    vec3 wide = texture2D(outer, uv).rgb;
    vec3 closeup = texture2D(inner, p * 2. + .5).rgb;
    vec3 rgb = mix(closeup, wide, smoothstep(.232,.25,edge));
    float luma = dot(rgb, vec3(.26,.64,.10));
    // Keep sea and shaded slopes distinct while preserving Sentinel's texture.
    color = mix(vec3(luma),rgb,.79) * vec3(.83,.94,1.04) + vec3(.005,.025,.048);
    color *= luminance;
    float sea = (1. - smoothstep(.04,.18,luma)) * (1.-smoothstep(1.,12.,point.y));
    color = mix(color, water + rgb * .44, sea);
  } else {
    color = mix(vec3(.26,.37,.35), vec3(.76,.75,.66), smoothstep(0.,1450.,point.y));
    color *= luminance;
    color = mix(water, color, smoothstep(.2,3.,point.y));
  }
  if (dnbr) {
    // Transparent black outside WWF coverage. Mipmaps blend displayed
    // colours for distant slopes without averaging ordinal class numbers.
    vec4 classes = texture2D(severity, point.xz / severitySpan + .5);
    float relief = mix(1., luminance, .43);
    color = color * (1. - .89 * classes.a) + .89 * relief * classes.rgb;
  }
  if (perimeter) {
    // A signed distance texture keeps fill and outline on the very same triangles.
    vec2 maskUV = point.xz / burnSpan + .5;
    float distancePx = (texture2D(footprint,maskUV).r*255. - 128.)*.25;
    float pixel = max(.5, length(fwidth(maskUV) * vec2(textureSize(footprint,0))) * .62);
    float d = distancePx / min(pixel,12.);
    float inside = smoothstep(-.55,.55,d);
    float stroke = 1. - smoothstep(.05,.90,abs(d));
    float glow = exp(-abs(d)*.8) * (1.-smoothstep(22.,30.,abs(distancePx)));
    vec3 hot = vec3(.98,.184,.042) * (luminance*.65 + dot(color,vec3(.35,.55,.10))*.75);
    if (dnbr) {
      // Suppress sub-pixel loops when zoomed out so the boundary doesn't
      // blanket the fine-grained severity pattern on smaller screens.
      float weight = mix(.92, .51, smoothstep(2.,11.,pixel));
      color = mix(color, vec3(.18,.08,.04), glow*weight*.56);
      color = mix(color, vec3(1.,.95,.84), stroke*weight);
    } else {
      color = mix(color,hot,.59 * inside);
      color += vec3(.24,.037,.003) * glow;
      color = mix(color, vec3(1.,.55,.22), stroke*.95);
    }
  }
  if (antinero) {
    vec4 work = texture2D(works, (point.xz-workFrame.xy)/workFrame.z + .5);
    if (nearFrame.z > 0.) {
      vec2 local = (point.xz-nearFrame.xy)/nearFrame.z;
      vec4 detail = texture2D(worksNear, local + .5);
      float border = max(abs(local.x), abs(local.y));
      work = mix(detail, work, smoothstep(.44,.49,border));
    }
    color = color * (1. - work.a) + work.rgb;
  }
  float haze = smoothstep(.03,1.06, (depth-eyeDistance) / (.45*span));
  color = mix(color,vec3(.49,.60,.65),.74*haze);
  color = mix(color,vec3(.18,.255,.29), smoothstep(.415,.5,edge));
  gl_FragColor = vec4(color,1.);
}
