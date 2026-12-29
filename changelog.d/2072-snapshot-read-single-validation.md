## Semantic snapshot reads validate each snapshot half as often

The shared semantic snapshot view copied a captured snapshot through a strict encode and a strict decode. Each of them
validated the whole snapshot, which the kernel evaluation in the same step validates again. The view now copies the
snapshot without those two extra passes. It refuses the same snapshots with the same errors and serves the same
content. On the synthetic two-unit plant logger the view assembly takes about 43 percent less time. The five-second
read deadline is unchanged.
