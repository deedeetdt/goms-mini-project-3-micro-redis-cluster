# Run from the project root after experiments/run.py, using base R.
d <- "experiments/results"
placement <- read.csv(file.path(d, "placement.csv"))
latency <- read.csv(file.path(d, "latency.csv"))
overhead <- read.csv(file.path(d, "overhead.csv"))
blue <- "#246B91"
orange <- "#AC5215"
png(file.path(d, "placement.png"), width=1320, height=580, res=130)
par(mfrow=c(1, 2), mar=c(4.3, 4.6, 2.3, 1.0))
add <- subset(placement, operation=="add")
remove <- subset(placement, operation=="remove")
plot(seq_len(nrow(add)), add$max_over_mean, type="b", pch=19, col=blue, lwd=2,
     ylim=c(1, max(add$max_over_mean)*1.1), xaxt="n", xlab="Virtual nodes per storage node",
     ylab="Fullest node / mean load", main="Balance across four nodes")
axis(1, at=seq_len(nrow(add)), labels=add$vnodes)
abline(h=1, lty=3)
pos <- barplot(rbind(100*add$moved/add$key_count, 100*remove$moved/remove$key_count),
        names.arg=add$vnodes, beside=TRUE, col=c(blue,orange), ylim=c(0,100),
        ylab="Keys changing owner (%)", xlab="Virtual nodes per storage node",
        main="Movement on join and leave")
points(pos[1,], 100*add$modulo_moved/add$key_count,pch=4,col=blue)
points(pos[2,], 100*remove$modulo_moved/remove$key_count,pch=4,col=orange)
legend("topright", c("Add fifth","Remove fourth","Modulo baseline"), bty="n",
       pch=c(15,15,4), col=c(blue,orange,"#444444"), horiz=TRUE, cex=.72)
dev.off()

png(file.path(d, "runtime.png"), width=1320, height=580, res=130)
par(mfrow=c(1,2), mar=c(4.3, 4.6, 2.3, 1.0))
mid <- subset(latency, phase=="during")
levels <- c("stable","moving")
m <- sapply(levels, function(group) c(median(mid$p50_us[mid$group==group]),
                                      median(mid$p99_us[mid$group==group])))/1000
barplot(m, beside=TRUE, names.arg=levels, col=c(blue,orange), ylab="GET latency (ms)",
        ylim=c(0,max(m)*1.18), main="Latency during node addition")
legend("topleft", legend=c("p50","p99"), fill=c(blue,orange), bty="n", cex=.85)
v <- sapply(c("direct","router"), function(mode) median(overhead$ops_per_second[overhead$path==mode]))/1000
bars <- barplot(v, names.arg=c("Standalone","Through router"), col=c(blue,orange),
                ylab="GET operations / second (thousands)", ylim=c(0,max(v)*1.18),
                main="Single-node throughput")
text(bars, v, labels=round(v,1), pos=3)
dev.off()
