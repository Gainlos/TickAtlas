/**
 * Dynamic-window WebGL2 RG8 Texture + Fragment Shader LUT + Gamma + Zero-Latency UV Drag/Zoom Preview
 * with automatic Canvas 2D fallback.
 */

export interface HeatmapRenderOpts {
  width: number
  height: number
  dpr: number
  plotRect: { left: number; top: number; width: number; height: number }
  gamma: number
  showHeatmap: boolean
  showBid: boolean
  showAsk: boolean
  /** Instant UV transform [scaleX, offsetX, scaleY, offsetY] for 60fps drag/zoom preview */
  uvTransform?: [number, number, number, number]
}

function decodeBase64(b64: string): Uint8Array {
  const bin = atob(b64)
  const out = new Uint8Array(bin.length)
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i)
  return out
}

export class HeatmapRenderer {
  private canvas: HTMLCanvasElement
  private gl: WebGL2RenderingContext | null = null
  private program: WebGLProgram | null = null
  private texture: WebGLTexture | null = null
  private uniforms: Record<string, WebGLUniformLocation | null> = {}
  private texW = 0
  private texH = 0
  private rawBytes: Uint8Array | null = null
  readonly backend: 'WebGL2 RG8' | 'Canvas2D'

  constructor(canvas: HTMLCanvasElement) {
    this.canvas = canvas
    const gl = canvas.getContext('webgl2', { alpha: false, antialias: false, powerPreference: 'high-performance' })
    if (gl && this.initWebGL2(gl)) {
      this.gl = gl
      this.backend = 'WebGL2 RG8'
    } else {
      this.backend = 'Canvas2D'
    }
  }

  get vramBytes(): number {
    return this.texW * this.texH * 2
  }

  get textureDims(): [number, number] {
    return [this.texW, this.texH]
  }

  private initWebGL2(gl: WebGL2RenderingContext): boolean {
    const vsSrc = `#version 300 es
      in vec2 a_pos;
      out vec2 v_uv;
      void main() {
        v_uv = a_pos * 0.5 + 0.5;
        gl_Position = vec4(a_pos, 0.0, 1.0);
      }
    `
    const fsSrc = `#version 300 es
      precision highp float;
      in vec2 v_uv;
      out vec4 fragColor;

      uniform sampler2D u_tex;
      uniform vec4 u_plotRect;
      uniform vec4 u_uvTransform; // (scaleX, offsetX, scaleY, offsetY)
      uniform float u_gamma;
      uniform float u_showHeatmap;
      uniform float u_showBid;
      uniform float u_showAsk;

      vec3 bidLUT(float t) {
        vec3 c0 = vec3(0.031, 0.047, 0.075);
        vec3 c1 = vec3(0.27, 0.07, 0.13);
        vec3 c2 = vec3(0.68, 0.16, 0.28);
        vec3 c3 = vec3(0.97, 0.44, 0.36);
        vec3 c4 = vec3(1.00, 0.87, 0.55);
        if (t < 0.25) return mix(c0, c1, t / 0.25);
        if (t < 0.55) return mix(c1, c2, (t - 0.25) / 0.30);
        if (t < 0.82) return mix(c2, c3, (t - 0.55) / 0.27);
        return mix(c3, c4, (t - 0.82) / 0.18);
      }

      vec3 askLUT(float t) {
        vec3 c0 = vec3(0.031, 0.047, 0.075);
        vec3 c1 = vec3(0.04, 0.20, 0.22);
        vec3 c2 = vec3(0.08, 0.50, 0.44);
        vec3 c3 = vec3(0.24, 0.82, 0.65);
        vec3 c4 = vec3(0.84, 0.98, 0.72);
        if (t < 0.25) return mix(c0, c1, t / 0.25);
        if (t < 0.55) return mix(c1, c2, (t - 0.25) / 0.30);
        if (t < 0.82) return mix(c2, c3, (t - 0.55) / 0.27);
        return mix(c3, c4, (t - 0.82) / 0.18);
      }

      vec3 mixSideLUT(float t) {
        vec3 c0 = vec3(0.031, 0.047, 0.075);
        vec3 c1 = vec3(0.35, 0.24, 0.45);
        vec3 c2 = vec3(0.85, 0.60, 0.25);
        return t < 0.5 ? mix(c0, c1, t * 2.0) : mix(c1, c2, (t - 0.5) * 2.0);
      }

      void main() {
        vec3 bg = vec3(0.031, 0.047, 0.075);
        if (u_showHeatmap < 0.5) {
          fragColor = vec4(bg, 1.0);
          return;
        }
        float px = (v_uv.x - u_plotRect.x) / u_plotRect.z;
        float py = (v_uv.y - u_plotRect.y) / u_plotRect.w;
        if (px < 0.0 || px > 1.0 || py < 0.0 || py > 1.0) {
          fragColor = vec4(bg, 1.0);
          return;
        }
        float u = px * u_uvTransform.x + u_uvTransform.y;
        float v = py * u_uvTransform.z + u_uvTransform.w;
        if (u < 0.0 || u > 1.0 || v < 0.0 || v > 1.0) {
          fragColor = vec4(bg, 1.0);
          return;
        }
        vec2 s = texture(u_tex, vec2(u, v)).rg;
        if (s.r <= 0.001 || s.g <= 0.001) {
          fragColor = vec4(bg, 1.0);
          return;
        }
        float t = clamp(pow(s.r, 1.0 / max(0.25, u_gamma)), 0.0, 1.0);
        if (s.g > 0.75) {
          if (u_showAsk < 0.5) { fragColor = vec4(bg, 1.0); return; }
          fragColor = vec4(askLUT(t), 1.0);
        } else if (s.g < 0.25) {
          if (u_showBid < 0.5) { fragColor = vec4(bg, 1.0); return; }
          fragColor = vec4(bidLUT(t), 1.0);
        } else {
          if (u_showBid < 0.5 && u_showAsk < 0.5) { fragColor = vec4(bg, 1.0); return; }
          fragColor = vec4(mixSideLUT(t), 1.0);
        }
      }
    `
    const compile = (type: number, src: string) => {
      const sh = gl.createShader(type)
      if (!sh) return null
      gl.shaderSource(sh, src)
      gl.compileShader(sh)
      if (!gl.getShaderParameter(sh, gl.COMPILE_STATUS)) return null
      return sh
    }
    const vs = compile(gl.VERTEX_SHADER, vsSrc)
    const fs = compile(gl.FRAGMENT_SHADER, fsSrc)
    if (!vs || !fs) return false
    const prog = gl.createProgram()
    if (!prog) return false
    gl.attachShader(prog, vs)
    gl.attachShader(prog, fs)
    gl.linkProgram(prog)
    if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) return false

    const buf = gl.createBuffer()
    gl.bindBuffer(gl.ARRAY_BUFFER, buf)
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, 1, 1]), gl.STATIC_DRAW)
    const loc = gl.getAttribLocation(prog, 'a_pos')
    gl.enableVertexAttribArray(loc)
    gl.vertexAttribPointer(loc, 2, gl.FLOAT, false, 0, 0)

    this.program = prog
    this.texture = gl.createTexture()
    this.uniforms = {
      tex: gl.getUniformLocation(prog, 'u_tex'),
      plotRect: gl.getUniformLocation(prog, 'u_plotRect'),
      uvTransform: gl.getUniformLocation(prog, 'u_uvTransform'),
      gamma: gl.getUniformLocation(prog, 'u_gamma'),
      showHeatmap: gl.getUniformLocation(prog, 'u_showHeatmap'),
      showBid: gl.getUniformLocation(prog, 'u_showBid'),
      showAsk: gl.getUniformLocation(prog, 'u_showAsk'),
    }
    return true
  }

  upload(width: number, height: number, base64Data: string): void {
    const bytes = decodeBase64(base64Data)
    this.texW = Math.max(1, width)
    this.texH = Math.max(1, height)
    this.rawBytes = bytes

    if (this.gl && this.texture) {
      const gl = this.gl
      gl.bindTexture(gl.TEXTURE_2D, this.texture)
      gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1)
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE)
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE)
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST)
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST)
      gl.texImage2D(gl.TEXTURE_2D, 0, gl.RG8, this.texW, this.texH, 0, gl.RG, gl.UNSIGNED_BYTE, bytes)
    }
  }

  render(opts: HeatmapRenderOpts): void {
    const { width, height, dpr, plotRect, gamma, showHeatmap, showBid, showAsk } = opts
    const uv = opts.uvTransform ?? [1, 0, 1, 0]

    if (this.gl && this.program && this.texture) {
      const gl = this.gl
      gl.viewport(0, 0, this.canvas.width, this.canvas.height)
      gl.useProgram(this.program)
      gl.activeTexture(gl.TEXTURE0)
      gl.bindTexture(gl.TEXTURE_2D, this.texture)
      gl.uniform1i(this.uniforms.tex, 0)
      const bottom = height - (plotRect.top + plotRect.height)
      gl.uniform4f(
        this.uniforms.plotRect,
        plotRect.left / Math.max(1, width),
        bottom / Math.max(1, height),
        plotRect.width / Math.max(1, width),
        plotRect.height / Math.max(1, height),
      )
      gl.uniform4f(this.uniforms.uvTransform, uv[0], uv[1], uv[2], uv[3])
      gl.uniform1f(this.uniforms.gamma, gamma)
      gl.uniform1f(this.uniforms.showHeatmap, showHeatmap ? 1 : 0)
      gl.uniform1f(this.uniforms.showBid, showBid ? 1 : 0)
      gl.uniform1f(this.uniforms.showAsk, showAsk ? 1 : 0)
      gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4)
      return
    }

    const ctx = this.canvas.getContext('2d')
    if (!ctx) return
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    ctx.fillStyle = '#080c13'
    ctx.fillRect(0, 0, width, height)
    if (!showHeatmap || !this.rawBytes || !this.texW || !this.texH) return

    const cw = plotRect.width / (this.texW * Math.max(1e-6, uv[0]))
    const ch = plotRect.height / (this.texH * Math.max(1e-6, uv[2]))
    ctx.save()
    ctx.beginPath()
    ctx.rect(plotRect.left, plotRect.top, plotRect.width, plotRect.height)
    ctx.clip()
    for (let y = 0; y < this.texH; y++) {
      const py = plotRect.top + plotRect.height - ((y + 1) / this.texH - uv[3]) / Math.max(1e-6, uv[2]) * plotRect.height
      for (let x = 0; x < this.texW; x++) {
        const px = plotRect.left + ((x / this.texW - uv[1]) / Math.max(1e-6, uv[0])) * plotRect.width
        if (px + cw < plotRect.left || px > plotRect.left + plotRect.width) continue
        const idx = (y * this.texW + x) * 2
        const r = this.rawBytes[idx]
        const g = this.rawBytes[idx + 1]
        if (!r || !g) continue
        const isAsk = g > 190
        const isBid = g < 64
        if ((isAsk && !showAsk) || (isBid && !showBid)) continue
        const t = Math.pow(r / 255, 1 / Math.max(0.25, gamma))
        ctx.fillStyle = isAsk
          ? `rgba(38, 212, 174, ${(0.1 + 0.8 * t).toFixed(3)})`
          : isBid
            ? `rgba(255, 98, 122, ${(0.1 + 0.8 * t).toFixed(3)})`
            : `rgba(244, 197, 104, ${(0.15 + 0.75 * t).toFixed(3)})`
        ctx.fillRect(px, py, cw + 0.4, ch + 0.4)
      }
    }
    ctx.restore()
  }
}
