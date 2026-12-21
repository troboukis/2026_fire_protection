varying vec2 ground;
uniform vec2 halfExtent;
uniform sampler2D silhouette;
uniform float reach;

void main() {
  vec2 d = abs(ground) - halfExtent;
  float edge = length(max(d,0.));
  float contact = .22*exp(-edge/240.) + .10*exp(-edge/1150.);
  float z = .5 + ground.y / (2.*halfExtent.y);
  float limit = texture2D(silhouette,vec2(.5,z)).r * reach;
  float blur = 110. + edge*.115;
  float shadow = 1. - smoothstep(-blur,blur,max(d.y,max(ground.x-halfExtent.x, d.x-limit)));
  float falloff = smoothstep(.3,1.95,length(ground/halfExtent));
  vec3 paper = mix(vec3(.975,.974,.96),vec3(.922,.927,.934),falloff);
  vec3 color = mix(paper,vec3(.51,.59,.72),shadow*.81);
  gl_FragColor = vec4(color * (1.-contact),1.);
}
