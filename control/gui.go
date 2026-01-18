package main

import (
	"fmt"
	"sort"
	"sync"
	"time"

	pb "razpravljalnica/proto/razpravljalnica"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
)

type ControlGUI struct {
	app          *tview.Application
	chainView    *tview.TextView
	nodesTable   *tview.Table
	eventsView   *tview.TextView
	statsView    *tview.TextView
	helpView     *tview.TextView
	
	server       *ControlPlaneServer
	events       []string
	maxEvents    int
	
	mu           sync.RWMutex
	running      bool
}

func NewControlGUI(server *ControlPlaneServer) *ControlGUI {
	return &ControlGUI{
		server:    server,
		events:    make([]string, 0),
		maxEvents: 100,
		running:   false,
	}
}

func (g *ControlGUI) Run() error {
	app := tview.NewApplication()
	g.app = app
	g.running = true

	g.createUI()
	g.setupInputHandlers()

	go func() {
		time.Sleep(100 * time.Millisecond)
		g.refresh()
		go g.startAutoRefresh()
	}()

	go func() {
		time.Sleep(200 * time.Millisecond)
		g.logEvent("[yellow]═══ Control Plane Dashboard ═══[white]")
		g.logEvent("[gray]System ready[white]")
	}()

	return app.Run()
}


func (g *ControlGUI) Start() {
	if g.app != nil {
		g.logEvent("[gray]Waiting for nodes to register...[white]")
	}
}

func (g *ControlGUI) createUI() {
	g.chainView = tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(false).
		SetTextAlign(tview.AlignCenter)
	g.chainView.SetBorder(true).SetTitle(" Chain ")
	
	g.nodesTable = tview.NewTable().
		SetBorders(false).
		SetSelectable(false, false)
	g.nodesTable.SetBorder(true).SetTitle(" Nodes Status ")
	
	g.eventsView = tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(true).
		SetChangedFunc(func() {
			if g.app != nil {
				g.app.Draw()
			}
		})
	g.eventsView.SetBorder(true).SetTitle(" Logs ")
	
	g.statsView = tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(false)
	g.statsView.SetBorder(true).SetTitle(" Statistics ")
	
	g.helpView = tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(false)
	g.helpView.SetBorder(true).SetTitle(" Info ")
	g.helpView.SetText(
		"Display updates\n" +
		"automatically every\n" +
		"500ms\n\n" +
		"[green]●[white] Healthy node\n" +
		"[red]●[white] Failed node\n" +
		"[yellow]●[white] New node")
	
	topSection := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(g.chainView, 5, 0, false).
		AddItem(g.statsView, 8, 0, false)
	
	middleSection := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(g.nodesTable, 0, 2, false).
		AddItem(g.helpView, 25, 0, false)
	
	layout := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(topSection, 13, 0, false).
		AddItem(middleSection, 0, 2, false).
		AddItem(g.eventsView, 0, 1, false)
	
	if g.app != nil {
		g.app.SetRoot(layout, true)
	}
}

func (g *ControlGUI) setupInputHandlers() {
	g.app.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
		switch event.Rune() {
		case 'q', 'Q':
			g.running = false
			g.app.Stop()
			return nil
		case 'r', 'R':
			go g.refresh()
			return nil
		case 'c', 'C':
			g.clearEvents()
			return nil
		}
		
		switch event.Key() {
		case tcell.KeyCtrlC:
			g.running = false
			g.app.Stop()
			return nil
		}
		
		return event
	})
}

func (g *ControlGUI) startAutoRefresh() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	
	for g.running {
		<-ticker.C
		g.refresh()
	}
}

func (g *ControlGUI) refresh() {
	if g.chainView != nil {
		g.updateChainView()
	}
	if g.nodesTable != nil {
		g.updateNodesTable()
	}
	if g.statsView != nil {
		g.updateStatsView()
	}
}

func (g *ControlGUI) updateChainView() {
	if g.chainView == nil || g.server == nil {
		return
	}
	
	g.server.mu.RLock()
	chain := make([]*pb.NodeInfo, len(g.server.chain))
	copy(chain, g.server.chain)
	g.server.mu.RUnlock()
	
	if g.app == nil {
		return
	}
	
	g.app.QueueUpdateDraw(func() {
		g.chainView.Clear()
		
		if len(chain) == 0 {
			fmt.Fprintf(g.chainView, "\n[gray]No nodes in chain[white]")
			return
		}
		
		fmt.Fprintf(g.chainView, "\n")
		
		for i, node := range chain {
			g.server.mu.RLock()
			nodeState, exists := g.server.nodes[node.NodeId]
			healthy := exists && nodeState.healthy
			g.server.mu.RUnlock()
			
			var color string
			if healthy {
				if i == 0 {
					color = "green"
				} else if i == len(chain)-1 {
					color = "blue"
				} else {
					color = "cyan"
				}
			} else {
				color = "red"
			}
			
			fmt.Fprintf(g.chainView, "[%s]┌─────────┐[white]", color)
			if i < len(chain)-1 {
				fmt.Fprintf(g.chainView, " → ")
			}
		}
		
		fmt.Fprintf(g.chainView, "\n")
		
		for i, node := range chain {
			g.server.mu.RLock()
			nodeState, exists := g.server.nodes[node.NodeId]
			healthy := exists && nodeState.healthy
			g.server.mu.RUnlock()
			
			var color string
			if healthy {
				if i == 0 {
					color = "green"
				} else if i == len(chain)-1 {
					color = "blue"
				} else {
					color = "cyan"
				}
			} else {
				color = "red"
			}
			
			nodeIDShort := node.NodeId
			if len(nodeIDShort) > 7 {
				nodeIDShort = nodeIDShort[:7]
			}
			
			fmt.Fprintf(g.chainView, "[%s]│%-7s│[white]", color, nodeIDShort)
			if i < len(chain)-1 {
				fmt.Fprintf(g.chainView, "   ")
			}
		}
		
		fmt.Fprintf(g.chainView, "\n")
		
		for i := range chain {
			g.server.mu.RLock()
			nodeState, exists := g.server.nodes[chain[i].NodeId]
			healthy := exists && nodeState.healthy
			g.server.mu.RUnlock()
			
			var color string
			if healthy {
				if i == 0 {
					color = "green"
				} else if i == len(chain)-1 {
					color = "blue"
				} else {
					color = "cyan"
				}
			} else {
				color = "red"
			}
			
			fmt.Fprintf(g.chainView, "[%s]└─────────┘[white]", color)
			if i < len(chain)-1 {
				fmt.Fprintf(g.chainView, " → ")
			}
		}
	})
}

func (g *ControlGUI) updateNodesTable() {
	if g.nodesTable == nil || g.server == nil || g.app == nil {
		return
	}
	
	g.server.mu.RLock()
	nodes := make(map[string]*NodeState)
	for k, v := range g.server.nodes {
		nodes[k] = v
	}
	g.server.mu.RUnlock()

	nodeIDs := make([]string, 0, len(nodes))
	for id := range nodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)
	
	g.app.QueueUpdateDraw(func() {
		g.nodesTable.Clear()
		
		headers := []string{"Status", "Node ID", "Address", "Uptime", "Last Seen"}
		for col, header := range headers {
			cell := tview.NewTableCell(header).
				SetTextColor(tcell.ColorYellow).
				SetAttributes(tcell.AttrBold).
				SetAlign(tview.AlignCenter)
			g.nodesTable.SetCell(0, col, cell)
		}
		
		now := time.Now()
		for i, nodeID := range nodeIDs {
			node := nodes[nodeID]
			row := i + 1

			var statusText, statusColor string
			if node.healthy {
				if now.Sub(node.joinedAt) < 10*time.Second {
					statusText = "●"
					statusColor = "yellow"
				} else {
					statusText = "●"
					statusColor = "green"
				}
			} else {
				statusText = "●"
				statusColor = "red"
			}
			
			g.nodesTable.SetCell(row, 0, tview.NewTableCell(statusText).
				SetTextColor(tcell.GetColor(statusColor)).
				SetAlign(tview.AlignCenter))
			
			g.nodesTable.SetCell(row, 1, tview.NewTableCell(nodeID).
				SetTextColor(tcell.ColorWhite).
				SetAlign(tview.AlignLeft))
			
			g.nodesTable.SetCell(row, 2, tview.NewTableCell(node.info.Address).
				SetTextColor(tcell.ColorGray).
				SetAlign(tview.AlignLeft))
			
			uptime := now.Sub(node.joinedAt)
			uptimeStr := formatDuration(uptime)
			g.nodesTable.SetCell(row, 3, tview.NewTableCell(uptimeStr).
				SetTextColor(tcell.ColorLightCyan).
				SetAlign(tview.AlignRight))
			
			lastSeen := now.Sub(node.lastSeen)
			var lastSeenStr string
			var lastSeenColor tcell.Color
			if lastSeen < 3*time.Second {
				lastSeenStr = "now"
				lastSeenColor = tcell.ColorGreen
			} else if lastSeen < 5*time.Second {
				lastSeenStr = fmt.Sprintf("%ds", int(lastSeen.Seconds()))
				lastSeenColor = tcell.ColorYellow
			} else {
				lastSeenStr = fmt.Sprintf("%ds", int(lastSeen.Seconds()))
				lastSeenColor = tcell.ColorRed
			}
			g.nodesTable.SetCell(row, 4, tview.NewTableCell(lastSeenStr).
				SetTextColor(lastSeenColor).
				SetAlign(tview.AlignRight))
		}
	})
}

func (g *ControlGUI) updateStatsView() {
	if g.statsView == nil || g.server == nil || g.app == nil {
		return
	}
	
	g.server.mu.RLock()
	totalNodes := len(g.server.nodes)
	chainLength := len(g.server.chain)
	
	healthyCount := 0
	for _, node := range g.server.nodes {
		if node.healthy {
			healthyCount++
		}
	}
	g.server.mu.RUnlock()
	
	g.app.QueueUpdateDraw(func() {
		g.statsView.Clear()
		
		fmt.Fprintf(g.statsView, "\n")
		fmt.Fprintf(g.statsView, "  [yellow]Total Nodes:[white] %d\n", totalNodes)
		fmt.Fprintf(g.statsView, "  [yellow]Chain Length:[white] %d\n", chainLength)
		fmt.Fprintf(g.statsView, "  [yellow]Healthy Nodes:[white] [green]%d[white] / %d\n", healthyCount, totalNodes)
		
		if totalNodes > 0 {
			healthPct := float64(healthyCount) / float64(totalNodes) * 100
			var healthColor string
			if healthPct >= 80 {
				healthColor = "green"
			} else if healthPct >= 50 {
				healthColor = "yellow"
			} else {
				healthColor = "red"
			}
			fmt.Fprintf(g.statsView, "  [yellow]Health:[white] [%s]%.0f%%[white]\n", healthColor, healthPct)
		}
		
		fmt.Fprintf(g.statsView, "\n  [gray]Updated: %s[white]", time.Now().Format("15:04:05"))
	})
}

func (g *ControlGUI) logEvent(msg string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	
	timestamp := time.Now().Format("15:04:05")
	event := fmt.Sprintf("[gray]%s[white] %s", timestamp, msg)
	
	g.events = append(g.events, event)
	if len(g.events) > g.maxEvents {
		g.events = g.events[1:]
	}

	if g.app != nil {
		g.app.QueueUpdateDraw(func() {
			g.eventsView.Clear()
			for _, e := range g.events {
				fmt.Fprintf(g.eventsView, "%s\n", e)
			}
			g.eventsView.ScrollToEnd()
		})
	}
}

func (g *ControlGUI) clearEvents() {
	g.mu.Lock()
	g.events = make([]string, 0)
	g.mu.Unlock()
	
	g.app.QueueUpdateDraw(func() {
		g.eventsView.Clear()
	})
}

func formatDuration(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	} else if d < time.Hour {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	} else {
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
}