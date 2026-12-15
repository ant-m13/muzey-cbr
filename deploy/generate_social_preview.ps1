Add-Type -AssemblyName System.Drawing

$bitmap = [System.Drawing.Bitmap]::new(1200, 630)
$graphics = [System.Drawing.Graphics]::FromImage($bitmap)
$graphics.SmoothingMode = [System.Drawing.Drawing2D.SmoothingMode]::AntiAlias
$graphics.TextRenderingHint = [System.Drawing.Text.TextRenderingHint]::AntiAliasGridFit
$background = [System.Drawing.ColorTranslator]::FromHtml('#f2f2f2')
$ink = [System.Drawing.SolidBrush]::new([System.Drawing.ColorTranslator]::FromHtml('#292929'))
$accent = [System.Drawing.SolidBrush]::new([System.Drawing.ColorTranslator]::FromHtml('#fae84b'))
$muted = [System.Drawing.SolidBrush]::new([System.Drawing.ColorTranslator]::FromHtml('#555b61'))
$heading = [System.Drawing.Font]::new('Arial', 48, [System.Drawing.FontStyle]::Bold)
$label = [System.Drawing.Font]::new('Arial', 20, [System.Drawing.FontStyle]::Regular)
try {
    $graphics.Clear($background)
    $graphics.FillRectangle($accent, 70, 76, 20, 20)
    $graphics.DrawString('НЕОФИЦИАЛЬНЫЙ МОНИТОРИНГ', $label, $muted, 108, 72)
    $graphics.DrawString('Свободные места', $heading, $ink, 66, 180)
    $graphics.DrawString('на экскурсии', $heading, $ink, 66, 262)
    $graphics.DrawString('Музея Банка России', $heading, $ink, 66, 344)
    $graphics.FillRectangle($accent, 70, 505, 1060, 5)
    $graphics.DrawString('Проверка мест и уведомления в Telegram', $label, $muted, 70, 540)
    $destination = Join-Path (Split-Path $PSScriptRoot -Parent) 'web/social-preview.png'
    $bitmap.Save($destination, [System.Drawing.Imaging.ImageFormat]::Png)
} finally {
    $heading.Dispose()
    $label.Dispose()
    $muted.Dispose()
    $accent.Dispose()
    $ink.Dispose()
    $graphics.Dispose()
    $bitmap.Dispose()
}
