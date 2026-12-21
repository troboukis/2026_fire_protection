// Display-referred RGB, as in the full terrain viewer. Sample every
// data layer at the original local UTM coordinates on the same mesh.
varying vec3 point;
uniform vec2 halfExtent;
uniform float span, burnSpan, severitySpan;
uniform sampler2D inner, footprint, illumination, severity;
uniform bool satellite, perimeter, dnbr;

void main() {
  if (any(greaterThan(abs(point.xz),halfExtent))) discard;
  vec2 cells = vec2(textureSize(illumination,0));
  vec2 uv = point.xz / (2.*halfExtent) * (1.-1./cells) + .5;
  float light = texture2D(illumination,uv).r - .502;
  float diffuse = clamp(1. + 1.57*light,.39,1.59);
  vec3 tint = mix(vec3(.76,.88,1.08),vec3(1.04,1.01,.96),smoothstep(-.4,.15,light));
  vec3 water = vec3(.055,.205,.251);
  vec3 color;
  if (satellite) {
    vec3 rgb = texture2D(inner,point.xz * 2. / span + .5).rgb;
    float luma = dot(rgb,vec3(.26,.64,.10));
    color = mix(vec3(luma),rgb,.74) * vec3(.85,.96,1.04) + vec3(.008,.031,.05);
    color *= diffuse*tint;
    color -= .47*max(color-.72,0.);
    float sea = (1.-smoothstep(.05,.20,luma)) * (1.-smoothstep(.5,10.,point.y));
    color = mix(color,water + rgb * vec3(.51,.86,.89),sea);
  } else {
    color = mix(vec3(.53,.60,.48),vec3(.92,.86,.74),smoothstep(0.,1350.,point.y));
    color = mix(water,color * diffuse*tint,smoothstep(.2,3.,point.y));
  }
  if (dnbr) {
    vec4 classes = texture2D(severity,point.xz/severitySpan+.5);
    color = color * (1.-.91*classes.a) + .91 * mix(1.,diffuse,.38) * classes.rgb;
  }
  if (perimeter) {
    vec2 maskUV = point.xz / burnSpan + .5;
    float distancePx = (texture2D(footprint,maskUV).r*255. - 128.)*.25;
    float pixel = max(.5, length(fwidth(maskUV)*vec2(textureSize(footprint,0))) * .62);
    float d = distancePx / min(pixel,12.);
    float inside = smoothstep(-.55,.55,d);
    float stroke = 1.-smoothstep(.06,.89,abs(d));
    if (dnbr) {
      color = mix(color,vec3(1.,.96,.84),stroke*mix(.86,.43,smoothstep(2.,11.,pixel)));
    } else {
      float strength = .63*diffuse + dot(color,vec3(.29,.41,.10));
      vec3 hot = vec3(1.,.176,.037) * strength;
      color = mix(color,hot,.72*inside);
      color = mix(color,vec3(1.,.48,.13),.94*stroke);
    }
  }
  gl_FragColor = vec4(color,1.);
}
